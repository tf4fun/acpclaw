use super::*;
use crate::acp::{ResidentWorker, WorkerStatus};
use crate::config::{AgentConfig, Channels};
use crate::types::ChatType;
use agent_client_protocol::schema::v1::SessionId;
use anyhow::anyhow;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

#[test]
fn wildcard_admits_chat_without_owner_privileges() {
    for kind in [ChannelKind::Weixin, ChannelKind::Qqbot] {
        let mut cfg = router_config();
        cfg.channels.weixin.enabled = kind == ChannelKind::Weixin;
        cfg.channels.qqbot.enabled = kind == ChannelKind::Qqbot;
        cfg.channels.weixin.allow_from = Some(vec!["*".into()]);
        cfg.channels.qqbot.allow_from = Some(vec!["*".into()]);
        for sender in ["any", "*"] {
            let message = dm(kind, sender, "id", "/recall secret");
            assert!(channel_allows(&cfg, kind, sender));
            assert!(recall::request(&cfg, &message).unwrap().is_err());
        }
    }
}

// ---- local recall -----------------------------------------------------

#[tokio::test]
async fn recall_fails_closed_and_never_queues_bad_arguments() {
    let kind = ChannelKind::Weixin;
    let home = tempfile::tempdir().unwrap();
    for (owners, second) in [
        (None, false),
        (Some(vec!["me".into(), "other".into()]), false),
        (Some(vec!["me".into()]), true),
        (Some(vec!["me".into()]), false),
    ] {
        let mut config = router_config();
        config.agents[0].home_dir = home.path().into();
        config.channels.weixin.enabled = true;
        config.channels.qqbot.enabled = second;
        let single = !second && owners.as_ref().is_some_and(|ids| ids.len() == 1);
        config.channels.weixin.allow_from = owners;
        let channel = FakeChannel::new(kind, 2000);
        let worker = FakeWorker::new(false);
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        let long = format!("/recall {}", "长".repeat(65));
        let third = if single {
            long.as_str()
        } else {
            "/recall secret"
        };
        for (id, text) in [
            ("1", "/recall"),
            ("2", "/recall a\nb"),
            ("3", third),
            ("4", "/status"),
        ] {
            send_dm(&tx, kind, "me", id, text).await;
        }
        wait_until(|| channel.any_text_containing("waiting:")).await;
        let replies = channel.texts();
        assert_eq!(replies.len(), 4);
        for reply in &replies[..3] {
            assert!(reply.contains(if single { "用法" } else { "单主人" }));
        }
        assert!(worker.started_texts().is_empty());
        finish_router(token, handle).await;
    }
}

#[tokio::test]
async fn recall_shared_busy_uses_routed_home_and_original_sender() {
    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    for (dir, value) in [(&home, "本人的计划"), (&other, "其他人的计划")] {
        std::fs::create_dir(dir.path().join("memory")).unwrap();
        std::fs::write(dir.path().join("memory/index.md"), value).unwrap();
    }
    let mut config = router_config();
    config.agents[0].home_dir = home.path().into();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    config.agents[0].routes.push(make_route(None, Some("me")));
    let mut fallback = agent("fallback", vec![]);
    fallback.home_dir = other.path().into();
    config.agents.insert(0, fallback);
    config.default_agent = Some("fallback".into());
    config.channels.weixin.enabled = true;
    config.channels.weixin.allow_from = Some(vec!["me".into()]);
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 2000);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "me", "0", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;
    let query = "/recall 计划";
    for msg in [
        inbound(kind, ChatType::Group, "group", "me", "1", query),
        dm(kind, "other", "2", query),
        dm(kind, "me", "2", query),
        dm(kind, "me", "2", query),
        dm(kind, "me", "3", "/status"),
    ] {
        tx.send(msg).await.unwrap();
    }
    wait_until(|| channel.any_text_containing("waiting:")).await;
    assert!(channel.any_text_containing("waiting: 0"));
    wait_until(|| channel.texts().len() >= 3).await;
    assert_eq!(channel.texts().len(), 3);
    assert_eq!(channel.texts_for_chat("group"), ["请私聊使用 /recall。"]);
    assert!(
        channel
            .texts_for_chat("me")
            .iter()
            .any(|s| s.contains("本人的计划"))
    );
    assert!(!channel.any_text_containing("其他人"));
    worker.gate.notify_one();
    finish_router(token, handle).await;
}

// ---- pure helpers -----------------------------------------------------

fn chat(kind: ChannelKind, chat_type: ChatType, chat_id: &str) -> crate::types::ChatKey {
    crate::types::ChatKey {
        channel: kind,
        chat_type,
        chat_id: chat_id.to_string(),
    }
}

fn inbound(
    kind: ChannelKind,
    chat_type: ChatType,
    chat_id: &str,
    peer_id: &str,
    msg_id: &str,
    text: &str,
) -> InboundMessage {
    InboundMessage {
        quote: None,
        attachments: vec![],
        chat: chat(kind, chat_type, chat_id),
        peer_id: peer_id.to_string(),
        msg_id: msg_id.to_string(),
        text: text.to_string(),
        reply_context: None,
    }
}

fn agent(name: &str, routes: Vec<crate::config::Route>) -> AgentConfig {
    AgentConfig {
        reply_mode: Default::default(),
        tools: false,
        save_memory_on_new: false,
        inbox_retention_days: 0,
        session_scope: Default::default(),
        name: name.to_string(),
        home_dir: PathBuf::from("/tmp"),
        command: vec!["true".to_string()],
        env: Default::default(),
        model: None,
        permission_mode: Default::default(),
        routes,
    }
}

fn make_route(chat_id: Option<&str>, peer_id: Option<&str>) -> crate::config::Route {
    crate::config::Route {
        channel: ChannelKind::Weixin,
        chat_id: chat_id.map(str::to_string),
        peer_id: peer_id.map(str::to_string),
    }
}

fn precedence_config() -> Config {
    let mut config = Config {
        attachment_wait_secs: 5,
        timezone: None,
        schedules: vec![],
        log_level: "info".into(),
        state_dir: PathBuf::from("state"),
        default_agent: Some("global".into()),
        agents: vec![
            agent("by-chat", vec![make_route(Some("grp-1"), None)]),
            agent("by-peer", vec![make_route(None, Some("peer-1"))]),
            agent("chan-default", vec![]),
            agent("global", vec![]),
        ],
        channels: Channels::default(),
    };
    config.channels.weixin.default_agent = Some("chan-default".into());
    config
}

#[test]
fn route_precedence_chat_then_peer_then_channel_then_global() {
    let mut config = precedence_config();
    // A peer match must not shadow a later exact chat match.
    config.agents.reverse();

    let msg = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "grp-1",
        "peer-1",
        "m1",
        "hi",
    );
    assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "by-chat");

    let msg = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "other-grp",
        "peer-1",
        "m2",
        "hi",
    );
    assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "by-peer");

    let msg = inbound(
        ChannelKind::Weixin,
        ChatType::Dm,
        "someone",
        "someone",
        "m3",
        "hi",
    );
    assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "chan-default");

    // QQ has no channel default here, so the global default applies.
    let msg = inbound(
        ChannelKind::Qqbot,
        ChatType::Dm,
        "someone",
        "someone",
        "m4",
        "hi",
    );
    assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "global");
}

#[test]
fn route_unmatched_returns_none_and_groups_share_a_turn_key() {
    let mut config = precedence_config();
    config.default_agent = None;
    config.channels.weixin.default_agent = None;

    let msg = inbound(
        ChannelKind::Qqbot,
        ChatType::Dm,
        "nobody",
        "nobody",
        "m1",
        "hi",
    );
    assert!(route(&config, &msg).unwrap().is_none());

    // Two different senders in the same group share one TurnKey.
    let config = precedence_config();
    let alice = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "grp-1",
        "alice",
        "m5",
        "hi",
    );
    let bob = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "grp-1",
        "bob",
        "m6",
        "hi",
    );
    assert_eq!(
        route(&config, &alice).unwrap(),
        route(&config, &bob).unwrap()
    );
}

#[test]
fn parse_command_matches_exact_trimmed_commands_only() {
    assert_eq!(parse_command("/new"), Some(SlashCommand::New));
    assert_eq!(parse_command("  /new  "), Some(SlashCommand::New));
    assert_eq!(parse_command("\n/stop\t"), Some(SlashCommand::Stop));
    assert_eq!(parse_command("/status"), Some(SlashCommand::Status));
    assert_eq!(parse_command("/jobs"), Some(SlashCommand::Jobs));
    assert_eq!(parse_command(" /full\n"), Some(SlashCommand::Full));
    assert_eq!(parse_command("/full text"), None);
    assert_eq!(parse_command("/model "), Some(SlashCommand::Model(None)));
    assert_eq!(
        parse_command("/model\tprovider/model "),
        Some(SlashCommand::Model(Some("provider/model".into())))
    );
    for (alias, canonical) in [
        ("/reset", "/new"),
        ("/models", "/model"),
        ("/commands", "/help"),
        ("/sessions", "/resume"),
        ("/sessions 5", "/resume 5"),
        ("/id", "/whoami"),
        ("/cron", "/jobs"),
        ("/cron list", "/jobs"),
        ("/q rm 2", "/queue rm 2"),
        ("/v full", "/verbose full"),
    ] {
        assert_ne!(parse_command(alias), None, "{alias}");
        assert_eq!(parse_command(alias), parse_command(canonical));
    }
    assert_eq!(parse_command("/NEW"), None);
    assert!(parse_command("/new please").is_some());
    assert_eq!(parse_command("/status quo"), None);
    assert_eq!(parse_command("say /new"), None);
    assert_eq!(parse_command(""), None);
    assert_eq!(parse_command("/hello"), None);
}

fn assert_lossless(text: &str, max: usize) {
    let max_chars = NonZeroUsize::new(max).unwrap();
    let parts = chunks(text, max_chars);
    assert_eq!(parts.concat(), text, "lossless for max={max}");
    for part in &parts {
        assert!(!part.is_empty());
        assert!(part.chars().count() <= max, "chunk {part:?} over max={max}");
    }
    if text.is_empty() {
        assert!(parts.is_empty());
    }
}

#[test]
fn chunks_empty_short_and_exact() {
    assert!(chunks("", NonZeroUsize::new(5).unwrap()).is_empty());
    assert_eq!(
        chunks("hello", NonZeroUsize::new(5).unwrap()),
        vec!["hello"]
    );
    assert_eq!(
        chunks("hello world", NonZeroUsize::new(11).unwrap()),
        vec!["hello world"]
    );
}

#[test]
fn chunks_hard_splits_long_words_on_char_boundaries() {
    assert_eq!(
        chunks("abcdefghij", NonZeroUsize::new(3).unwrap()),
        vec!["abc", "def", "ghi", "j"]
    );
    // Multi-byte scalars are never split and count as one char each.
    assert_eq!(
        chunks("héllo🌍x", NonZeroUsize::new(3).unwrap()),
        vec!["hél", "lo🌍", "x"]
    );
    assert_eq!(
        chunks("🌍🌍🌍🌍", NonZeroUsize::new(2).unwrap()),
        vec!["🌍🌍", "🌍🌍"]
    );
}

#[test]
fn chunks_prefers_whitespace_and_is_lossless() {
    assert_eq!(
        chunks("hello world again", NonZeroUsize::new(11).unwrap()),
        vec!["hello ", "world again"]
    );
    assert_eq!(
        chunks("one two three four", NonZeroUsize::new(8).unwrap()),
        vec!["one two ", "three ", "four"]
    );
    for text in [
        "hello world foo bar baz",
        "one\ntwo\tthree  four",
        "  leading spaces and words after",
        "trailing spaces   ",
        "nospaceatallinthislongword",
        "héllo 🌍 wörld ünïcode text here",
        "a b c d e f g h i j k l m",
    ] {
        for max in [1usize, 2, 3, 5, 8, 13, 2000] {
            assert_lossless(text, max);
        }
    }
}

#[test]
fn dedup_cache_detects_duplicates_per_channel() {
    let mut cache = DedupCache::new(Duration::from_secs(60), 16);
    let now = Instant::now();
    let key: DedupKey = (ChannelKind::Weixin, "m1".into());
    assert!(!cache.seen(key.clone(), now));
    assert!(cache.seen(key.clone(), now + Duration::from_secs(1)));
    // The same msg_id on the other channel is independent.
    assert!(!cache.seen((ChannelKind::Qqbot, "m1".into()), now));
    assert!(cache.seen((ChannelKind::Qqbot, "m1".into()), now));
}

#[test]
fn dedup_cache_expires_after_ttl() {
    let ttl = Duration::from_secs(60);
    let mut cache = DedupCache::new(ttl, 16);
    let t0 = Instant::now();
    let key: DedupKey = (ChannelKind::Weixin, "m1".into());
    assert!(!cache.seen(key.clone(), t0));
    assert!(cache.seen(key.clone(), t0 + ttl - Duration::from_nanos(1)));
    // At (and after) the TTL the id may be reused.
    assert!(!cache.seen(key.clone(), t0 + ttl));
    // The reinsertion starts a fresh TTL window.
    assert!(cache.seen(key.clone(), t0 + ttl + Duration::from_secs(1)));
}

#[test]
fn dedup_cache_evicts_oldest_first_at_capacity() {
    let mut cache = DedupCache::new(Duration::from_secs(600), 3);
    let now = Instant::now();
    let key = |id: &str| (ChannelKind::Weixin, id.into());
    assert!(!cache.seen(key("a"), now));
    assert!(!cache.seen(key("b"), now));
    assert!(!cache.seen(key("c"), now));
    assert!(cache.seen(key("a"), now));
    assert_eq!(cache.len(), 3);

    // Inserting a fourth evicts the oldest ("a").
    assert!(!cache.seen(key("d"), now));
    assert_eq!(cache.len(), 3);
    assert!(cache.seen(key("c"), now));
    assert!(cache.seen(key("d"), now));
    // "a" was evicted, so it counts as new (and now evicts "b").
    assert!(!cache.seen(key("a"), now));
    assert!(!cache.seen(key("b"), now));
}

#[test]
fn dedup_keeps_complete_platform_ids_without_confusing_prefixes_or_channels() {
    let mut cache = DedupCache::default();
    let t = Instant::now();
    let prefix = "z".repeat(256 * 1024);
    for channel in [ChannelKind::Weixin, ChannelKind::Qqbot] {
        for tail in ["x", "y"] {
            let key = (channel, Arc::from(format!("{prefix}{tail}").as_str()));
            assert!(!cache.seen(key.clone(), t));
            assert!(cache.seen(key, t));
        }
    }
    assert_eq!(cache.len(), 4);
    // The expiry queue and index should share each full platform ID.
    for (key, _) in &cache.order {
        let (indexed, _) = cache.entries.get_key_value(key).unwrap();
        assert_eq!(key.1.as_ptr(), indexed.1.as_ptr());
    }
    assert!(
        cache
            .order
            .iter()
            .all(|((_, id), _)| id.starts_with(&prefix) && id.len() == prefix.len() + 1)
    );
}

#[test]
fn dedup_reinsertion_survives_expiry_of_an_older_queue_entry() {
    let ttl = Duration::from_secs(10);
    let mut cache = DedupCache::new(ttl, 2);
    let start = Instant::now();
    let key = |s: &str| (ChannelKind::Weixin, s.into());
    // If the clock steps back, the head may expire later than its successor.
    assert!(!cache.seen(key("a"), start + Duration::from_secs(2)));
    assert!(!cache.seen(key("b"), start));
    assert!(!cache.seen(key("b"), start + ttl));
    assert!(cache.seen(key("b"), start + ttl + Duration::from_secs(3)));
    assert_eq!(cache.len(), 1);
}

#[test]
fn dedup_cache_defaults_match_spec() {
    assert_eq!(DEDUP_TTL, Duration::from_secs(600));
    assert_eq!(DEDUP_CAPACITY, 4096);
    let mut cache = DedupCache::default();
    let now = Instant::now();
    for i in 0..DEDUP_CAPACITY {
        assert!(!cache.seen((ChannelKind::Weixin, format!("m{i}").into()), now));
    }
    assert_eq!(cache.len(), DEDUP_CAPACITY);
    assert!(cache.seen((ChannelKind::Weixin, "m0".into()), now));
    assert!(!cache.seen((ChannelKind::Weixin, "overflow".into()), now));
    assert_eq!(cache.order.capacity(), DEDUP_CAPACITY);
    assert_eq!(cache.len(), DEDUP_CAPACITY);
    assert!(!cache.seen((ChannelKind::Weixin, "m0".into()), now));
}

// ---- fakes ------------------------------------------------------------

struct FakeWorker {
    started: Mutex<Vec<(String, String)>>,
    prompting: Mutex<HashSet<crate::types::ChatKey>>,
    cancelled: Mutex<HashSet<crate::types::ChatKey>>,
    gate: Arc<Notify>,
    new_calls: AtomicUsize,
    fail_new: bool,
}

impl FakeWorker {
    fn new(fail_new: bool) -> Arc<Self> {
        Arc::new(Self {
            started: Mutex::new(Vec::new()),
            prompting: Mutex::new(HashSet::new()),
            cancelled: Mutex::new(HashSet::new()),
            gate: Arc::new(Notify::new()),
            new_calls: AtomicUsize::new(0),
            fail_new,
        })
    }

    fn started_texts(&self) -> Vec<String> {
        self.started
            .lock()
            .unwrap()
            .iter()
            .map(|(_, text)| text.clone())
            .collect()
    }
}

impl ResidentWorker for FakeWorker {
    fn prompt(
        &self,
        chat: crate::types::ChatKey,
        text: String,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        Box::pin(async move {
            self.started
                .lock()
                .unwrap()
                .push((chat.chat_id.clone(), text.clone()));
            if text == "boom" {
                return Err(anyhow!("worker exploded"));
            }
            self.prompting.lock().unwrap().insert(chat.clone());
            if text.starts_with("block") {
                self.gate.notified().await;
                self.prompting.lock().unwrap().remove(&chat);
                if self.cancelled.lock().unwrap().remove(&chat) {
                    return Ok(TurnResult::Cancelled);
                }
                if text == "block-then-fail" {
                    return Err(anyhow!("worker exploded"));
                }
                return Ok(TurnResult::Completed(format!("echo:{text}").into()));
            }
            self.prompting.lock().unwrap().remove(&chat);
            if text == "long-text" {
                return Ok(TurnResult::Completed(
                    "**1234567890ABCDEF**".to_owned().into(),
                ));
            }
            if let Some(path) = text
                .strip_prefix("[Attachment saved: ")
                .and_then(|s| s.strip_suffix(" (image/png)]"))
            {
                return Ok(TurnResult::Completed(
                    format!("received\nMEDIA:{path}").into(),
                ));
            }
            if let Some(steps) = text.strip_prefix("steps:") {
                let mut reply = crate::acp::Reply::default();
                for step in steps.split('|') {
                    reply.push(step, true, true);
                }
                return Ok(TurnResult::Completed(reply));
            }
            if let Some(text) = text.strip_prefix("partial:") {
                return Ok(TurnResult::Partial(text.into()));
            }
            Ok(TurnResult::Completed(format!("echo:{text}").into()))
        })
    }

    fn new_session(&self, _chat: crate::types::ChatKey) -> BoxFuture<'_, Result<SessionId>> {
        Box::pin(async move {
            let n = self.new_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_new {
                return Err(anyhow!("cannot create session"));
            }
            Ok(SessionId::new(format!("sess-{n}")))
        })
    }

    fn cancel(&self, chat: crate::types::ChatKey) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let was_prompting = self.prompting.lock().unwrap().contains(&chat);
            if was_prompting {
                self.cancelled.lock().unwrap().insert(chat);
                self.gate.notify_one();
            }
            Ok(was_prompting)
        })
    }

    fn status(&self, chat: &crate::types::ChatKey) -> WorkerStatus {
        WorkerStatus {
            plan: None,
            usage: None,
            phase: WorkerPhase::Ready,
            pid: Some(4242),
            uptime: Some(Duration::from_secs(7)),
            session_id: Some(SessionId::new("sess-live")),
            prompting: self.prompting.lock().unwrap().contains(chat),
        }
    }
}

struct FakePool {
    map: HashMap<String, Arc<dyn ResidentWorker>>,
}

impl WorkerPool for FakePool {
    fn worker(&self, agent: &str) -> Option<Arc<dyn ResidentWorker>> {
        self.map.get(agent).cloned()
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { Ok(()) })
    }
}

struct FakeChannel {
    hold: Mutex<Option<(CancellationToken, CancellationToken)>>,
    media: Mutex<Vec<(PathBuf, ReplyContext)>>,
    typing: Mutex<Vec<bool>>,
    kind: ChannelKind,
    max: NonZeroUsize,
    sent: Mutex<Vec<OutboundMessage>>,
    attempts: AtomicUsize,
    fail_at: AtomicUsize,
    fail_remaining: Mutex<usize>,
}

impl FakeChannel {
    fn new(kind: ChannelKind, max: usize) -> Arc<Self> {
        Arc::new(Self {
            hold: Default::default(),
            media: Default::default(),
            typing: Default::default(),
            kind,
            max: NonZeroUsize::new(max).unwrap(),
            sent: Mutex::new(Vec::new()),
            attempts: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(0),
            fail_remaining: Mutex::new(0),
        })
    }

    fn texts(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|m| m.text.clone())
            .collect()
    }

    fn texts_for_chat(&self, chat_id: &str) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.chat.chat_id == chat_id)
            .map(|m| m.text.clone())
            .collect()
    }

    fn any_text_containing(&self, needle: &str) -> bool {
        self.texts().iter().any(|text| text.contains(needle))
    }

    fn set_fail_remaining(&self, count: usize) {
        *self.fail_remaining.lock().unwrap() = count;
    }
}

impl Channel for FakeChannel {
    fn strip_markdown(&self) -> bool {
        true
    }

    fn send_media(
        &self,
        _: ChatKey,
        context: ReplyContext,
        path: crate::media::MediaPath,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let file = crate::media::read(&path).await?;
            self.media.lock().unwrap().push((path.path, context));
            if file.name == "unknown.bin" {
                bail!("mock lost receipt");
            }
            Ok(())
        })
    }
    fn send_typing<'a>(
        &'a self,
        _chat: &'a ChatKey,
        _base: Option<&'a ReplyContext>,
        active: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.typing.lock().unwrap().push(active);
        })
    }

    fn kind(&self) -> ChannelKind {
        self.kind
    }

    fn max_chars(&self) -> NonZeroUsize {
        self.max
    }

    fn run(
        &self,
        _inbound: mpsc::Sender<InboundMessage>,
        _shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { Ok(()) })
    }

    fn send_chunk(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            let hold = self.hold.lock().unwrap().take();
            if let Some((started, resume)) = hold {
                started.cancel();
                resume.cancelled().await;
            }
            if attempt == self.fail_at.load(Ordering::SeqCst) {
                return Err(anyhow!("chunk failed"));
            }
            {
                let mut remaining = self.fail_remaining.lock().unwrap();
                if *remaining > 0 {
                    *remaining -= 1;
                    return Err(anyhow!("channel unavailable"));
                }
            }
            self.sent.lock().unwrap().push(message);
            Ok(())
        })
    }
}

#[tokio::test]
async fn final_chunks_advance_the_sequence_for_late_qq_tool_receipts() {
    let kind = ChannelKind::Qqbot;
    let ch = FakeChannel::new(kind, 3);
    let channel: Arc<dyn Channel> = ch.clone();
    let msg = dm(kind, "peer", "original", "prompt");
    let base = reply_base_for(&msg);
    let seq = AtomicUsize::new(1); // typing
    assert!(
        deliver(
            &channel,
            &msg.chat,
            &base,
            "abcdef",
            vec![],
            &seq,
            &CancellationToken::new()
        )
        .await
    );
    let sent = ch.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(matches!(
        sent[0].reply_context,
        ReplyContext::Qqbot { msg_seq: 2, .. }
    ));
    assert!(matches!(
        sent[1].reply_context,
        ReplyContext::Qqbot { msg_seq: 3, .. }
    ));
    // A task can commit after the MCP caller and its prompt have gone away.
    let next = || reply_context(&base, &msg.chat, seq.fetch_add(1, Ordering::SeqCst));
    assert!(matches!(next(), ReplyContext::Qqbot { msg_seq: 4, .. }));
    assert!(matches!(next(), ReplyContext::Proactive));
}

#[tokio::test(start_paused = true)]
async fn permission_ask_timeout_and_failed_delivery() {
    let channel = FakeChannel::new(ChannelKind::Weixin, 4000);
    let pending = Arc::new(approvals::Pending::default());
    let request = approvals::Request {
        pending: pending.clone(),
        channel: channel.clone(),
        chat: chat(ChannelKind::Weixin, ChatType::Dm, "original"),
        peer: "alice".into(),
        base: ReplyContext::Weixin {
            run_id: None,
            context_token: None,
        },
        sequence: Arc::default(),
        shutdown: CancellationToken::new(),
    };
    channel.set_fail_remaining(1);
    let start = tokio::time::Instant::now();
    assert_eq!(
        request
            .ask(&crate::acp::ApprovalDetails {
                kind: "read",
                fields: vec!["file".into()]
            })
            .await,
        crate::acp::ApprovalDecision::Cancelled
    );
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(
        request
            .ask(&crate::acp::ApprovalDetails {
                kind: "read",
                fields: vec!["file".into()]
            })
            .await,
        crate::acp::ApprovalDecision::Cancelled
    );
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert!(pending.lock().unwrap().is_empty());
    assert_eq!(channel.texts().len(), 1);
}

fn router_config() -> Config {
    Config {
        attachment_wait_secs: 5,
        timezone: None,
        schedules: vec![],
        log_level: "info".into(),
        state_dir: PathBuf::from("state"),
        default_agent: Some("a1".into()),
        agents: vec![agent("a1", vec![])],
        channels: Channels::default(),
    }
}

fn pool_with(worker: &Arc<FakeWorker>) -> HashMap<String, Arc<dyn ResidentWorker>> {
    let mut map: HashMap<String, Arc<dyn ResidentWorker>> = HashMap::new();
    map.insert("a1".into(), Arc::clone(worker) as Arc<dyn ResidentWorker>);
    map
}

type TestRouter = (
    mpsc::Sender<InboundMessage>,
    CancellationToken,
    tokio::task::JoinHandle<Result<()>>,
);

fn spawn_default(worker: &Arc<FakeWorker>, channel: &Arc<FakeChannel>) -> TestRouter {
    spawn_router(router_config(), pool_with(worker), vec![channel.clone()])
}

fn spawn_router(
    mut config: Config,
    workers: HashMap<String, Arc<dyn ResidentWorker>>,
    channels: Vec<Arc<FakeChannel>>,
) -> TestRouter {
    let pool: Arc<dyn WorkerPool> = Arc::new(FakePool { map: workers });
    let chans: Vec<Arc<dyn Channel>> = channels
        .into_iter()
        .map(|channel| channel as Arc<dyn Channel>)
        .collect();
    // Router startup now restores reminders even before the first command.
    let scratch =
        (config.state_dir == std::path::Path::new("state")).then(|| tempfile::tempdir().unwrap());
    if let Some(dir) = &scratch {
        config.state_dir = dir.path().into();
    }
    let router = build(Arc::new(config), pool, chans).unwrap();
    let (tx, rx) = mpsc::channel(128);
    let token = CancellationToken::new();
    let run = router.run(rx, token.clone());
    let handle = tokio::spawn(async move {
        let _scratch = scratch;
        run.await
    });
    (tx, token, handle)
}

async fn finish_router(token: CancellationToken, handle: tokio::task::JoinHandle<Result<()>>) {
    token.cancel();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("router should stop promptly")
        .unwrap()
        .unwrap();
}

async fn wait_until<F>(mut condition: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(2);
    while !condition() {
        assert!(Instant::now() < deadline, "condition not met within 2s");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// Paused-time tests also cross the real filesystem and blocking pool.
// Bound the real wait, not the number of scheduler polls or virtual ticks.
async fn advance_until(seconds: u64, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "condition not met while advancing simulated time"
        );
        tokio::time::advance(Duration::from_secs(seconds)).await;
    }
}

fn dm(kind: ChannelKind, peer: &str, msg_id: &str, text: &str) -> InboundMessage {
    inbound(kind, ChatType::Dm, peer, peer, msg_id, text)
}

async fn send_dm(
    tx: &mpsc::Sender<InboundMessage>,
    kind: ChannelKind,
    peer: &str,
    id: &str,
    text: &str,
) {
    tx.send(dm(kind, peer, id, text)).await.unwrap();
}

// ---- async router behaviour -------------------------------------------

fn state_test_job() -> crate::config::ScheduleConfig {
    toml::from_str(
        r#"
            name = "nightly"
            agent = "a1"
            every_secs = 1
            prompt = "timer"
            deliver = {channel="weixin", chat_type="dm", chat_id="me"}
        "#,
    )
    .unwrap()
}

#[tokio::test]
async fn unloaded_channel_keeps_private_tasks_pending_and_rechecks_access_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reminders.json");
    let setup = || {
        let mut config = router_config();
        config.state_dir = dir.path().into();
        config.channels.weixin.enabled = true;
        config.channels.weixin.allow_from = Some(vec!["me".into()]);
        config.channels.qqbot.enabled = true;
        config
    };
    let worker = FakeWorker::new(false);
    let data = serde_json::json!({"last":3,"items":[
        {"id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"me"},"peer":"me","agent":"a1","source":"s1","text":"pending","due":12,"daily":false,"failed":false,"kind":"prompt"},
        {"id":2,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"former"},"peer":"former","agent":"a1","source":"s2","text":"revoked","due":12,"daily":false,"failed":false},
        {"id":3,"chat":{"channel":"qqbot","chat_type":"dm","chat_id":"qq"},"peer":"qq","agent":"a1","source":"s3","text":"available","due":12,"daily":false,"failed":false}
    ]});
    std::fs::write(&path, data.to_string()).unwrap();
    let disk =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&path).unwrap()).unwrap();
    let qq = FakeChannel::new(ChannelKind::Qqbot, 2000);
    let (_tx, stop, task) = spawn_router(setup(), pool_with(&worker), vec![qq.clone()]);
    wait_until(|| disk()["items"].as_array().unwrap().len() == 2).await;
    finish_router(stop, task).await;
    assert!(qq.any_text_containing("available") && !qq.any_text_containing("pending"));
    let saved = disk();
    for i in 0..2 {
        assert_eq!(saved["items"][i]["failed"], false, "{saved}");
        assert_eq!(saved["items"][i]["due"], 12);
    }
    let wx = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (_tx, stop, task) = spawn_router(setup(), pool_with(&worker), vec![qq, wx.clone()]);
    wait_until(|| {
        let data = disk();
        data["items"].as_array().unwrap().len() == 1 && data["items"][0]["reason"] == "access"
    })
    .await;
    finish_router(stop, task).await;
    assert_eq!(worker.started_texts(), ["pending"]);
    assert!(wx.any_text_containing("echo:pending") && !wx.any_text_containing("revoked"));
}

#[tokio::test(start_paused = true)]
async fn unloaded_channel_does_not_claim_config_jobs_or_block_other_channels() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    config.channels.weixin.enabled = true;
    config.channels.qqbot.enabled = true;
    let mut active = state_test_job();
    active.name = "online".into();
    active.deliver.channel = ChannelKind::Qqbot;
    config.schedules = vec![state_test_job(), active];
    let qq = FakeChannel::new(ChannelKind::Qqbot, 2000);
    let worker = FakeWorker::new(false);
    let (tx, stop, task) = spawn_router(config, pool_with(&worker), vec![qq.clone()]);
    advance_until(1, || qq.any_text_containing("echo:timer")).await;
    send_dm(&tx, qq.kind(), "me", "jobs", "/jobs").await;
    advance_until(1, || qq.any_text_containing("nightly")).await;
    finish_router(stop, task).await;
    let raw = std::fs::read_to_string(dir.path().join("schedules.json")).unwrap();
    assert!(raw.contains("online") && !raw.contains("nightly"), "{raw}");
    assert!(qq.any_text_containing("nightly (a1): 通道未加载"));
}

#[tokio::test]
async fn corrupted_schedule_journal_is_preserved_without_taking_down_chat_or_reminders() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("schedules.json");
    let broken = b"{\"nightly\":";
    std::fs::write(&journal, broken).unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let mut job = state_test_job();
    job.every_secs = None;
    // A missed tick is always inside the catch-up window. The next live
    // tick must not land between baseline creation and the first poll.
    let minute = (std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() / 60 + 30) % 60;
    job.cron = Some(format!("{minute} * * * *"));
    job.catch_up_secs = Some(86400);
    config.schedules.push(job);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let worker = FakeWorker::new(false);
    let (tx, stop, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    wait_until(|| {
        task.is_finished()
            || std::fs::read(&journal)
                .is_ok_and(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).is_ok())
    })
    .await;
    assert!(
        !task.is_finished(),
        "broken schedule journal stopped the router"
    );
    assert!(std::fs::read_dir(dir.path()).unwrap().flatten().any(|e| {
        e.file_name()
            .to_string_lossy()
            .starts_with("schedules.json.corrupt-")
            && std::fs::read(e.path()).unwrap() == broken
    }));
    assert!(worker.started_texts().is_empty());
    for (id, text) in [("1", "hi"), ("2", "/jobs"), ("3", "/remind 1h test")] {
        send_dm(&tx, channel.kind(), "me", id, text).await;
    }
    wait_until(|| channel.texts().len() >= 3).await;
    assert!(channel.any_text_containing("echo:hi"));
    assert!(channel.any_text_containing("已设置提醒"));
    assert!(channel.any_text_containing("schedules.json") && channel.any_text_containing("重置"));
    finish_router(stop, task).await;
}

#[tokio::test(start_paused = true)]
async fn schedule_write_outage_skips_claim_notifies_once_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("schedules.json");
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let mut job = state_test_job();
    job.every_secs = Some(3600);
    config.schedules.push(job);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let worker = FakeWorker::new(false);
    let (tx, stop, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    wait_until(|| journal.is_file()).await;
    let outage = crate::storage_faults::inject(&journal, crate::storage_faults::Fault::DiskFull);
    advance_until(60, || {
        outage.writes() >= 6 && channel.any_text_containing("状态写入失败")
    })
    .await;
    assert!(worker.started_texts().is_empty());
    assert_eq!(channel.texts().len(), 1);
    send_dm(&tx, channel.kind(), "me", "j", "/jobs").await;
    wait_until(|| channel.any_text_containing("重试")).await;
    drop(outage);
    // The backoff now spans 32–60 virtual seconds. Poll on that clock.
    advance_until(1, || {
        std::fs::read_to_string(&journal)
            .unwrap()
            .contains("skipped")
    })
    .await;
    assert!(
        worker.started_texts().is_empty(),
        "replayed the skipped claim"
    );
    advance_until(60, || channel.any_text_containing("echo:timer")).await;
    assert_eq!(worker.started_texts(), ["timer"]);
    assert!(channel.any_text_containing("echo:timer"));
    finish_router(stop, task).await;
}

#[tokio::test(start_paused = true)]
async fn reminders_resume_after_io_errors_but_refuse_external_replacements() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let held = dir.path().join("held");
    std::fs::create_dir(&state).unwrap();
    let path = state.join("reminders.json");
    let mut config = router_config();
    config.state_dir = state.clone();
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(config, HashMap::new(), vec![channel.clone()]);
    let reply = |text: &'static str| {
        let tx = &tx;
        let channel = &channel;
        async move {
            let n = channel.texts().len();
            send_dm(tx, channel.kind(), "me", &n.to_string(), text).await;
            wait_until(|| channel.texts().len() > n).await;
            channel.texts()[n].clone()
        }
    };
    let recovered = || async {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let list = reply("/reminders").await;
            if list.contains("old") {
                break list;
            }
            assert!(Instant::now() < deadline, "{list}");
            tokio::time::advance(Duration::from_secs(1)).await;
        }
    };
    assert!(reply("/remind 1h old").await.contains("#1"));
    std::fs::rename(&state, &held).unwrap();
    assert!(reply("/remind 1h uncommitted").await.contains("不可用"));
    std::fs::rename(&held, &state).unwrap();
    recovered().await;
    assert!(reply("/remind 1h next").await.contains("#2"));
    let saved = std::fs::read(&path).unwrap();
    assert!(!String::from_utf8_lossy(&saved).contains("uncommitted"));
    let other = br#"{"last":500,"items":[]}"#;
    std::fs::write(&path, other).unwrap();
    assert!(reply("/cancel 1").await.contains("不可用"));
    tokio::time::advance(Duration::from_secs(65)).await;
    assert!(reply("/remind 1h bad").await.contains("不可用"));
    assert_eq!(std::fs::read(&path).unwrap(), other);
    std::fs::write(&path, saved).unwrap();
    let list = recovered().await;
    assert!(list.contains("old") && list.contains("next"), "{list}");
    finish_router(stop, task).await;
}

#[tokio::test(start_paused = true)]
async fn scheduled_prompt_obeys_configured_or_hourly_default_timeout() {
    for (settings, seconds) in [("", 3600), ("timeout_secs = 75", 75)] {
        let mut cfg = router_config();
        cfg.schedules.push(
            toml::from_str(&format!(
                r#"
                name = "long"
                agent = "a1"
                every_secs = 1
                prompt = "block"
                {settings}
                deliver = {{channel="weixin",chat_type="dm",chat_id="me"}}
            "#
            ))
            .unwrap(),
        );
        let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
        let worker = FakeWorker::new(false);
        let (_tx, stop, task) = spawn_router(cfg, pool_with(&worker), vec![channel.clone()]);
        wait_until(|| !worker.started_texts().is_empty()).await;
        tokio::time::advance(Duration::from_secs(seconds - 1)).await;
        tokio::task::yield_now().await;
        assert!(
            !worker.prompting.lock().unwrap().is_empty(),
            "expired early, expected {seconds}s"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        wait_until(|| channel.any_text_containing("timeout")).await;
        finish_router(stop, task).await;
    }
}

#[tokio::test(start_paused = true)]
async fn scheduled_timeout_unavailable_and_delivery_failure() {
    for (prompt, outcome, alert) in [
        ("block", "timeout", true),
        ("missing", "unavailable", true),
        ("ok", "delivery failed", false),
    ] {
        let mut cfg = router_config();
        cfg.timezone = Some("Asia/Tokyo".into());
        let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
        if !alert {
            channel.set_fail_remaining(1);
        }
        let worker = FakeWorker::new(false);
        let pool = if prompt == "missing" {
            HashMap::new()
        } else {
            pool_with(&worker)
        };
        cfg.schedules.push(
            toml::from_str(&format!(
                r#"
                name="daily"
                every_secs=3600
                agent="a1"
                prompt="{prompt}"
                deliver={{channel="weixin",chat_type="dm",chat_id="me"}}"#
            ))
            .unwrap(),
        );
        let (tx, stop, handle) = spawn_router(cfg, pool, vec![channel.clone()]);
        advance_until(60, || channel.attempts.load(Ordering::Relaxed) > 0).await;
        assert_eq!(channel.attempts.load(Ordering::Relaxed), 1, "{outcome}");
        if alert {
            assert!(channel.any_text_containing(outcome));
            assert!(channel.any_text_containing("/jobs"));
        } else {
            assert!(channel.texts().is_empty());
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !channel.any_text_containing(&format!("daily (a1): {outcome}")) {
            assert!(Instant::now() < deadline, "{outcome}");
            let n = channel.texts().len();
            send_dm(&tx, channel.kind(), "me", &n.to_string(), "/jobs").await;
            wait_until(|| channel.texts().len() > n).await;
        }
        assert!(channel.any_text_containing(&format!("daily (a1): {outcome}")));
        assert!(channel.any_text_containing("Asia/Tokyo"));
        assert_eq!(
            channel
                .texts()
                .iter()
                .filter(|m| m.contains("/jobs"))
                .count(),
            usize::from(alert)
        );
        finish_router(stop, handle).await;
    }
}

#[tokio::test]
async fn quotes_only_join_prompts_and_never_turn_into_commands() {
    let kind = ChannelKind::Weixin;
    let channel = FakeChannel::new(kind, 2000);
    let worker = FakeWorker::new(false);
    let (tx, stop, task) = spawn_default(&worker, &channel);
    send_dm(&tx, kind, "me", "0", "block").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    // Queue both messages before cancelling so the batch is deterministic.
    for (id, text) in [("1", "hello"), ("2", "[语音转文字] /new"), ("3", "/stop")] {
        let mut m = dm(kind, "me", id, text);
        m.quote = Some("[引用: /new]".into());
        tx.send(m).await.unwrap();
    }
    wait_until(|| channel.texts().len() == 2).await;
    assert_eq!(channel.texts()[0], "cancelled current turn");
    assert_eq!(
        worker.started_texts(),
        [
            "block",
            "[引用: /new]\nhello\n[引用: /new]\n[语音转文字] /new"
        ]
    );
    assert_eq!(worker.new_calls.load(Ordering::Relaxed), 0);
    finish_router(stop, task).await;
}

#[tokio::test]
async fn reminders_private_local_while_busy() {
    let dir = tempfile::tempdir().unwrap();
    let kind = ChannelKind::Weixin;
    let channel = FakeChannel::new(kind, 2000);
    let worker = FakeWorker::new(false);
    let mut cfg = router_config();
    cfg.state_dir = dir.path().into();
    cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
    cfg.channels.weixin.allow_from = Some(vec!["alice".into(), "bob".into()]);
    let (tx, stop, task) = spawn_router(cfg, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "alice", "0", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;
    for msg in [
        dm(kind, "eve", "1", "/remind 10m bad"),
        dm(kind, "alice", "1", "/remind 10m secret"),
        dm(kind, "alice", "1", "/remind 10m secret"),
        inbound(kind, ChatType::Group, "group", "alice", "2", "/reminders"),
        inbound(kind, ChatType::Dm, "alice", "bob", "3", "/cancel 1"),
        inbound(kind, ChatType::Dm, "alice", "bob", "4", "/reminders"),
        inbound(kind, ChatType::Dm, "else", "alice", "5", "/reminders"),
        dm(kind, "alice", "6", "/reminders"),
        dm(kind, "alice", "7", "/remind 1m MEDIA:/tmp/a"),
        dm(kind, "alice", "8", "/cancel 1"),
        dm(kind, "alice", "9", "/reminders"),
    ] {
        tx.send(msg).await.unwrap();
    }
    wait_until(|| channel.texts().len() >= 9).await;
    let replies = channel.texts_for_chat("alice");
    assert_eq!(replies.len(), 7);
    assert!(replies[0].contains("#1"));
    assert!(replies[1].contains("未找到"));
    assert!(replies[2].contains("暂无"));
    assert!(replies[3].contains("secret"));
    assert!(replies[4].contains("用法"));
    assert!(replies[5].contains("已取消"));
    assert!(replies[6].contains("暂无"));
    assert!(channel.texts_for_chat("group")[0].contains("私聊"));
    assert!(channel.texts_for_chat("else")[0].contains("暂无"));
    assert!(!channel.any_text_containing("MEDIA:"));
    assert_eq!(worker.started_texts(), ["block"]);
    finish_router(stop, task).await;
}

#[tokio::test]
async fn reminders_recover_claim_and_recheck() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reminders.json");
    let kind = ChannelKind::Qqbot;
    let config = || {
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
        cfg
    };
    let channel = FakeChannel::new(kind, 2000);
    let (tx, stop, task) = spawn_router(config(), HashMap::new(), vec![channel.clone()]);
    for (id, peer, text) in [
        ("1", "user", "/remind 1h once"),
        ("2", "user", "/remind daily 08:00 daily"),
        ("3", "blocked", "/remind 1h denied"),
        ("4", "changed", "/remind 1h rerouted"),
    ] {
        tx.send(inbound(kind, ChatType::Dm, "dest", peer, id, text))
            .await
            .unwrap();
    }
    wait_until(|| channel.texts().len() == 4).await;
    finish_router(stop, task).await;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    let load =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&path).unwrap()).unwrap();
    let mut snapshot = load();
    for item in snapshot["items"].as_array_mut().unwrap() {
        item["due"] = 86400.into();
    }
    std::fs::write(&path, snapshot.to_string()).unwrap();
    for round in 0..2 {
        let mut cfg = config();
        cfg.channels.qqbot.allow_from = Some(vec!["user".into(), "changed".into()]);
        cfg.agents.push(agent(
            "a2",
            vec![crate::config::Route {
                channel: kind,
                chat_id: None,
                peer_id: Some("changed".into()),
            }],
        ));
        let channel = FakeChannel::new(kind, 2000);
        channel.set_fail_remaining(usize::from(round == 0));
        let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
        if round == 0 {
            wait_until(|| channel.any_text_containing("daily")).await;
            let sent = channel.sent.lock().unwrap();
            assert_eq!(sent[0].chat.chat_id, "dest");
            assert!(matches!(sent[0].reply_context, ReplyContext::Proactive));
        }
        tx.send(inbound(
            kind,
            ChatType::Dm,
            "dest",
            "user",
            "5",
            "/reminders",
        ))
        .await
        .unwrap();
        wait_until(|| channel.any_text_containing("失败")).await;
        finish_router(stop, task).await;
        assert_eq!(
            channel.attempts.load(Ordering::SeqCst),
            if round == 0 { 3 } else { 1 }
        );
        assert!(!channel.any_text_containing("denied"));
        assert!(!channel.any_text_containing("rerouted"));
        let due = load()["items"][1]["due"].as_u64().unwrap();
        assert_eq!(due % 86400, 0);
        assert!(due > std::time::UNIX_EPOCH.elapsed().unwrap().as_secs());
    }
}

#[tokio::test]
async fn reminders_limits_and_successful_removal() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = router_config();
    cfg.state_dir = dir.path().into();
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
    // Verify the quota before creating any short-lived item. Wait for
    // its committed removal, since send and completion are separate.
    for i in 0..=16 {
        send_dm(&tx, channel.kind(), "u", &i.to_string(), "/remind 1d later").await;
    }
    wait_until(|| channel.any_text_containing("上限")).await;
    for (id, text) in [("cancel", "/cancel 16"), ("ping", "/remind 1s ping")] {
        send_dm(&tx, channel.kind(), "u", id, text).await;
    }
    wait_until(|| channel.any_text_containing("提醒 #17：ping")).await;
    wait_until(|| {
        let db: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("reminders.json")).unwrap())
                .unwrap();
        db["last"] == 17 && db["items"].as_array().unwrap().len() == 15
    })
    .await;
    let sent = channel.texts().len();
    send_dm(&tx, channel.kind(), "u", "list", "/reminders").await;
    wait_until(|| channel.texts().len() > sent).await;
    assert!(!channel.texts().last().unwrap().contains("ping"));
    finish_router(stop, task).await;
}

#[tokio::test(start_paused = true)]
async fn reminder_result_write_recovery_retries_only_the_result_and_not_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let path = dir.path().join("reminders.json");
    let persisted = serde_json::json!({"last":1,"items":[{
        "id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"alice"},
        "peer":"alice","agent":"a1","source":"old","text":"block","daily":false,
        "kind":"prompt","due":100,"failed":false
    }]});
    std::fs::write(&path, persisted.to_string()).unwrap();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    wait_until(|| worker.started_texts() == ["block"]).await;
    let fault = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DiskFull);
    worker.gate.notify_one();
    wait_until(|| fault.writes() >= 2).await;
    assert_eq!(channel.texts(), ["echo:block"]);
    let state =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(state()["items"][0]["failed"], true);
    send_dm(&tx, channel.kind(), "alice", "1", "/status").await;
    wait_until(|| channel.any_text_containing("waiting:")).await;
    assert!(
        channel.any_text_containing("reminders.json"),
        "{:?}",
        channel.texts()
    );
    drop(fault);
    wait_until(|| state()["items"] == serde_json::json!([])).await;
    assert_eq!(worker.started_texts(), ["block"]);
    assert_eq!(channel.texts().len(), 2);
    finish_router(stop, task).await;
}

#[tokio::test(start_paused = true)]
async fn directory_sync_warning_commits_reminder_and_sends_failure_notice_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let path = dir.path().join("reminders.json");
    let persisted = serde_json::json!({"last":1,"items":[{
        "id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"alice"},
        "peer":"alice","agent":"a1","source":"old","text":"block-then-fail","daily":false,
        "kind":"prompt","due":100,"failed":false
    }]});
    std::fs::write(&path, persisted.to_string()).unwrap();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (_tx, stop, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    wait_until(|| worker.started_texts() == ["block-then-fail"]).await;
    let fault = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DirectorySync);
    worker.gate.notify_one();
    wait_until(|| fault.writes() >= 2 || channel.any_text_containing("/reminders")).await;
    assert!(channel.any_text_containing("/reminders"));
    assert_eq!(fault.writes(), 1);
    let committed = std::fs::read_to_string(&path).unwrap();
    assert!(committed.contains(r#""reason":"execution""#), "{committed}");
    assert_eq!(worker.started_texts(), ["block-then-fail"]);
    assert_eq!(channel.texts().len(), 1);
    finish_router(stop, task).await;
}

#[tokio::test]
async fn directory_sync_warning_allows_followup_reminder_and_outbox_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = router_config();
    cfg.state_dir = dir.path().into();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(cfg, pool_with(&worker), vec![channel.clone()]);
    let fault =
        crate::storage_faults::inject(dir.path(), crate::storage_faults::Fault::DirectorySync);
    for (i, text) in ["/remind 1h work", "/cancel 1"].into_iter().enumerate() {
        send_dm(&tx, channel.kind(), "me", &i.to_string(), text).await;
        wait_until(|| channel.texts().len() > i).await;
        assert!(channel.texts()[i].contains("#1"), "{:?}", channel.texts());
    }
    channel.set_fail_remaining(1);
    send_dm(&tx, channel.kind(), "me", "failed", "lost").await;
    send_dm(&tx, channel.kind(), "me", "next", "barrier").await;
    wait_until(|| channel.any_text_containing("echo:barrier")).await;
    send_dm(&tx, channel.kind(), "me", "last", "/last").await;
    wait_until(|| channel.texts().len() == 4).await;
    assert!(channel.texts()[3].contains("echo:lost"));
    // Delivery is visible before the record is cleared. Stopping in between
    // legitimately keeps it for another /last.
    let outbox = dir.path().join("outbox.json");
    wait_until(|| std::fs::read_to_string(&outbox).unwrap() == "[]").await;
    finish_router(stop, task).await;
    assert_eq!(fault.writes(), 4);
}

#[tokio::test(start_paused = true)]
async fn empty_reminder_snapshot_recovers_only_after_repair_without_losing_chat() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let path = dir.path().join("reminders.json");
    std::fs::write(&path, b"").unwrap();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, channel.kind(), "alice", "a", "/reminders").await;
    send_dm(&tx, channel.kind(), "alice", "b", "hello").await;
    wait_until(|| channel.texts().len() == 2).await;
    assert!(channel.any_text_containing("不可用") && channel.any_text_containing("echo:hello"));
    assert!(std::fs::read(&path).unwrap().is_empty());
    let repaired = serde_json::json!({"last":1,"items":[{
        "id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"alice"},
        "peer":"alice","agent":"a1","source":"old","text":"repaired","daily":false,
        "due":100,"failed":false
    }]});
    std::fs::write(&path, repaired.to_string()).unwrap();
    wait_until(|| channel.any_text_containing("提醒 #1：repaired")).await;
    finish_router(stop, task).await;
}

#[tokio::test]
async fn reminders_restart_replay_and_damaged_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reminders.json");
    for round in 0..2 {
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
        let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
        send_dm(&tx, channel.kind(), "u", "same", "/remind 10m test").await;
        wait_until(|| channel.any_text_containing("#1")).await;
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["items"].as_array().unwrap().len(), 1);
        if round == 1 {
            std::fs::write(&path, "broken").unwrap();
            send_dm(&tx, channel.kind(), "u", "cancel", "/cancel 1").await;
            wait_until(|| channel.any_text_containing("不可用")).await;
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "broken");
        }
        finish_router(stop, task).await;
    }
}

#[tokio::test]
async fn reminders_corrupt_snapshot_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = router_config();
    cfg.state_dir = dir.path().into();
    let path = dir.path().join("reminders.json");
    std::fs::write(&path, "{broken").unwrap();
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
    send_dm(&tx, channel.kind(), "u", "1", "/remind 1h hi").await;
    wait_until(|| channel.any_text_containing("不可用")).await;
    finish_router(stop, task).await;
    assert_eq!(std::fs::read_to_string(path).unwrap(), "{broken");
}

#[tokio::test]
async fn help_is_local_while_busy_and_respects_admission() {
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 2000);
    let mut config = router_config();
    config.channels.weixin.allow_from = Some(vec!["owner".into()]);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "owner", "1", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;
    for (peer, id, text) in [
        ("stranger", "2", "/help"),
        ("owner", "2", " /help\n"),
        ("owner", "2", "/help"),
        ("owner", "3", "/status"),
    ] {
        send_dm(&tx, kind, peer, id, text).await;
    }
    wait_until(|| channel.any_text_containing("waiting:")).await;
    let replies = channel.texts();
    assert_eq!(replies.len(), 2);
    assert_eq!(channel.texts_for_chat("owner"), replies);
    for cmd in [
        "/help",
        "/whoami",
        "/status",
        "/stop",
        "/new",
        "/jobs",
        "/model",
        "/model <id>",
        "/queue",
        "/queue clear",
        "/verbose",
        "/approve CODE",
        "/deny CODE",
        "/remind ",
        "/reminders",
        "/cancel ",
        "/last",
        "/recall ",
    ] {
        assert!(replies[0].lines().any(|line| line.starts_with(cmd)));
    }
    for feature in [
        "计划",
        "用量",
        "通道",
        "定时任务",
        "Asia/Shanghai",
        "记忆",
        "引用",
        "语音",
    ] {
        assert!(replies[0].contains(feature), "{feature}");
    }
    assert!(replies[1].contains("waiting: 0"));
    assert_eq!(parse_command("/help me"), None);
    worker.gate.notify_one();
    finish_router(token, handle).await;
}

#[tokio::test]
async fn whoami_uses_only_the_admitted_dm_sender_even_when_shared_and_busy() {
    let wx = FakeChannel::new(ChannelKind::Weixin, 2000);
    let qq = FakeChannel::new(ChannelKind::Qqbot, 4000);
    let worker = FakeWorker::new(false);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    config.channels.weixin.allow_from = Some(vec!["me@im.wechat".into()]);
    config.channels.qqbot.allow_from = Some(vec!["user".into(), "member".into()]);
    let (tx, token, handle) =
        spawn_router(config, pool_with(&worker), vec![wx.clone(), qq.clone()]);
    send_dm(&tx, wx.kind(), "me@im.wechat", "1", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;

    let mut request = dm(wx.kind(), "me@im.wechat", "2", " /whoami\t");
    request.reply_context = Some(ReplyContext::Weixin {
        run_id: None,
        context_token: Some("private-token".into()),
    });
    for message in [
        request,
        dm(qq.kind(), "stranger", "3", "/id"),
        inbound(
            qq.kind(),
            ChatType::Dm,
            "destination",
            "user",
            "3",
            "/whoami",
        ),
        inbound(qq.kind(), ChatType::Group, "group", "member", "4", "/id"),
        dm(wx.kind(), "me@im.wechat", "5", "/status"),
    ] {
        tx.send(message).await.unwrap();
    }
    wait_until(|| wx.any_text_containing("waiting:")).await;
    assert_eq!(wx.texts().len(), 2);
    assert_eq!(wx.texts_for_chat("me@im.wechat")[0], "me@im.wechat");
    assert_eq!(qq.texts().len(), 2);
    assert_eq!(qq.texts_for_chat("destination"), ["user"]);
    assert_eq!(
        qq.texts_for_chat("group"),
        ["请私聊发送 /whoami 查看自己的 ID。"]
    );
    assert!(wx.any_text_containing("waiting: 0"));
    assert_eq!(worker.started_texts(), ["block"]);
    assert_eq!(parse_command("/whoami other"), None);
    worker.gate.notify_one();
    finish_router(token, handle).await;
}

fn pending_file(kind: ChannelKind, peer: &str, id: &str) -> InboundMessage {
    let mut message = dm(kind, peer, id, "");
    message
        .attachments
        .push(crate::types::InboundAttachment::unavailable(
            &reqwest::Client::new(),
        ));
    message
}

#[tokio::test(start_paused = true)]
async fn attachment_waits_for_text_preserves_quotes_and_uses_last_qq_id() {
    let worker = FakeWorker::new(false);
    let kind = ChannelKind::Qqbot;
    let ch = FakeChannel::new(kind, 4096);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    for (id, quote) in [("1", "image A"), ("1", "duplicate"), ("2", "image B")] {
        let mut msg = pending_file(kind, "me", id);
        msg.quote = Some(quote.into());
        tx.send(msg).await.unwrap();
    }
    // An unrelated chat is a barrier for the router, not for this FIFO.
    send_dm(&tx, kind, "other", "3", "now").await;
    advance_until(0, || ch.any_text_containing("echo:now")).await;
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(worker.started_texts(), ["now"]);
    let mut msg = dm(kind, "me", "4", "compare");
    msg.quote = Some("question".into());
    tx.send(msg).await.unwrap();
    advance_until(0, || !ch.texts_for_chat("me").is_empty()).await;
    assert_eq!(
        worker.started_texts(),
        [
            "now",
            "image A\n[Attachment could not be saved]\nimage B\n[Attachment could not be saved]\nquestion\ncompare"
        ]
    );
    let sent = ch.texts_for_chat("me");
    assert_eq!(sent.len(), 1);
    assert!(sent[0].contains("2 个附件未保存"));
    assert!(
        matches!(&ch.sent.lock().unwrap().last().unwrap().reply_context,ReplyContext::Qqbot {msg_id,msg_seq:1} if msg_id=="4")
    );
    finish_router(stop, handle).await;
}

#[tokio::test(start_paused = true)]
async fn attachment_wait_counts_as_waiting_clear_stop_and_shutdown_do_not_run_it() {
    let kind = ChannelKind::Weixin;
    let ch = FakeChannel::new(kind, 4096);
    let worker = FakeWorker::new(false);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    tx.send(pending_file(kind, "me", "1")).await.unwrap();
    for (id, command) in [
        ("2", "/queue"),
        ("3", "/status"),
        ("4", "/stop"),
        ("5", "/queue clear"),
    ] {
        send_dm(&tx, kind, "me", id, command).await;
    }
    advance_until(0, || ch.texts().len() >= 4).await;
    for needle in [
        "排队 1 条",
        "[附件]",
        "active: false\nwaiting: 1",
        "已取消 1 条",
        "已清理 0",
    ] {
        assert!(ch.any_text_containing(needle), "{needle} {:?}", ch.texts());
    }
    send_dm(&tx, kind, "me", "6", "continue").await;
    advance_until(0, || ch.any_text_containing("echo:continue")).await;
    tx.send(pending_file(kind, "me", "7")).await.unwrap();
    send_dm(&tx, kind, "me", "8", "/queue").await;
    advance_until(0, || ch.texts().len() >= 6).await;
    finish_router(stop, handle).await;
    assert_eq!(worker.started_texts(), ["continue"]);
}

#[tokio::test(start_paused = true)]
async fn attachment_deadline_slides_up_to_three_intervals_and_never_crosses_commands() {
    let kind = ChannelKind::Weixin;
    let ch = FakeChannel::new(kind, 4096);
    let worker = FakeWorker::new(false);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    for i in 0..4 {
        if i > 0 {
            tokio::time::advance(Duration::from_secs(4)).await;
        }
        tx.send(pending_file(kind, "me", &format!("file{i}")))
            .await
            .unwrap();
        send_dm(&tx, kind, "other", &format!("marker{i}"), "/whoami").await;
        advance_until(0, || ch.texts_for_chat("other").len() > i).await;
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    send_dm(&tx, kind, "me", "3", "/queue").await;
    advance_until(0, || ch.any_text_containing("排队")).await;
    assert!(worker.started_texts().is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    advance_until(0, || !worker.started_texts().is_empty()).await;
    assert_eq!(
        worker.started_texts(),
        [["[Attachment could not be saved]"; 4].join("\n")]
    );
    tx.send(pending_file(kind, "me", "4")).await.unwrap();
    send_dm(&tx, kind, "me", "5", "/help").await;
    send_dm(&tx, kind, "me", "6", "after").await;
    advance_until(5, || ch.any_text_containing("echo:after")).await;
    assert_eq!(
        &worker.started_texts()[1..],
        ["[Attachment could not be saved]", "after"]
    );
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn busy_batch_respects_sender_chat_command_and_quote_boundaries() {
    let kind = ChannelKind::Qqbot;
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(kind, 4096);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let (tx, stop, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
    send_dm(&tx, kind, "me", "start", "block").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    for (i, (room, sender, text)) in [
        ("r", "a", "first"),
        ("r", "a", "second"),
        ("r", "b", "foreign"),
        ("s", "b", "other"),
        ("s", "b", "/unknown"),
        ("s", "b", "before"),
        ("s", "b", "/status"),
        ("s", "b", "after"),
        ("s", "b", "/new"),
        ("s", "b", "last"),
        ("s", "b", "input"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut msg = inbound(kind, ChatType::Group, room, sender, &i.to_string(), text);
        if i < 2 {
            msg.quote = Some(format!("q{i}"));
        }
        tx.send(msg).await.unwrap();
    }
    send_dm(&tx, kind, "me", "barrier", "/status").await;
    wait_until(|| ch.any_text_containing("waiting: 10")).await;
    worker.gate.notify_one();
    wait_until(|| ch.any_text_containing("input")).await;
    assert_eq!(
        worker.started_texts(),
        [
            "block",
            "q0\nfirst\nq1\nsecond",
            "foreign",
            "other",
            "/unknown",
            "before",
            "after",
            "last\ninput"
        ]
    );
    assert_eq!(worker.new_calls.load(Ordering::SeqCst), 1);
    let sent = ch
        .sent
        .lock()
        .unwrap()
        .iter()
        .find(|m| m.text.contains("first"))
        .map(|m| m.reply_context.clone())
        .unwrap();
    assert!(matches!(sent,ReplyContext::Qqbot{msg_id,..} if msg_id=="1"));
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn busy_batch_limits_bytes_and_keeps_oversize_input_intact() {
    let kind = ChannelKind::Weixin;
    let ch = FakeChannel::new(kind, 65536);
    let worker = FakeWorker::new(false);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    send_dm(&tx, kind, "me", "0", "block").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    let large = "猫".repeat(6000);
    let almost = "x".repeat(16382);
    for (i, text) in [almost.as_str(), "1", "2", &large, "a", "b"]
        .into_iter()
        .enumerate()
    {
        send_dm(&tx, kind, "me", &format!("q{i}"), text).await;
    }
    send_dm(&tx, kind, "me", "s", "/status").await;
    wait_until(|| ch.any_text_containing("waiting: 6")).await;
    worker.gate.notify_one();
    wait_until(|| {
        ch.any_text_containing("b") && ch.texts().last().is_some_and(|s| s.ends_with('b'))
    })
    .await;
    assert_eq!(
        worker.started_texts(),
        ["block", &format!("{almost}\n1"), "2", &large, "a\nb"]
    );
    finish_router(stop, handle).await;
}

#[test]
fn attachment_wait_configuration_accepts_zero_and_custom_seconds() {
    for value in ["0", "2", "5"] {
        let text = format!("attachment_wait_secs = {value}\nagents=[]");
        assert_eq!(
            toml::from_str::<Config>(&text)
                .unwrap()
                .attachment_wait_secs
                .to_string(),
            value
        );
    }
    assert!(toml::from_str::<Config>("attachment_wait_secs = -1\nagents=[]").is_err());
}

#[tokio::test(start_paused = true)]
async fn busy_batch_stops_at_scheduled_work_and_keeps_its_own_reply_context() {
    let mut cfg = router_config();
    let mut timer = state_test_job();
    timer.every_secs = Some(30);
    cfg.schedules.push(timer);
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(kind, 4096);
    let (tx, stop, handle) = spawn_router(cfg, pool_with(&worker), vec![ch.clone()]);
    send_dm(&tx, kind, "me", "start", "block").await;
    advance_until(0, || !worker.started_texts().is_empty()).await;
    send_dm(&tx, kind, "me", "a", "A").await;
    send_dm(&tx, kind, "me", "b", "B").await;
    send_dm(&tx, kind, "other", "q", "/whoami").await;
    advance_until(0, || ch.any_text_containing("other")).await;
    // Observe the timer from another chat to avoid separating A/B and C/D.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut queried = 0;
    while !ch.any_text_containing("nightly (a1): running") {
        assert!(Instant::now() < deadline);
        tokio::time::advance(Duration::from_secs(30)).await;
        queried += 1;
        send_dm(&tx, kind, "other", &format!("s{queried}"), "/jobs").await;
        advance_until(0, || ch.texts_for_chat("other").len() > queried).await;
    }
    send_dm(&tx, kind, "me", "c", "C").await;
    send_dm(&tx, kind, "me", "d", "D").await;
    send_dm(&tx, kind, "me", "end", "/status").await;
    advance_until(0, || ch.any_text_containing("waiting: 5")).await;
    worker.gate.notify_one();
    advance_until(0, || ch.any_text_containing("C\nD")).await;
    assert_eq!(worker.started_texts(), ["block", "A\nB", "timer", "C\nD"]);
    assert!(
        ch.sent
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.text == "echo:timer" && matches!(m.reply_context, ReplyContext::Proactive))
    );
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn attachment_only_prompt_and_native_reply() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.attachment_wait_secs = 0;
    config.agents[0].home_dir = dir.path().into();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
    let (tx, stop, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut message = dm(ChannelKind::Qqbot, "user", "m1", "");
    message.attachments.push(crate::types::InboundAttachment {
        filename: "../__image__.png".into(),
        content_type: Some("image/png".into()),
        client: reqwest::Client::new(),
        url: format!("http://{}/file", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
        aes_key: None,
    });
    tx.send(message).await.unwrap();
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    stream.read_exact(&mut [0; 4]).await.unwrap();
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
        .await
        .unwrap();
    wait_until(|| !channel.media.lock().unwrap().is_empty()).await;
    assert_eq!(channel.texts(), ["received"]);
    let (path, context) = channel.media.lock().unwrap()[0].clone();
    assert_eq!(path.parent().unwrap(), dir.path().join(".inbox"));
    assert!(path.to_string_lossy().ends_with("__image__.png"));
    assert_eq!(std::fs::read(&path).unwrap(), b"abc");
    assert_eq!(
        worker.started_texts(),
        [format!(
            "[Attachment saved: {} (image/png)]",
            path.display()
        )]
    );
    assert!(matches!(context,ReplyContext::Qqbot{msg_id,msg_seq:2} if msg_id=="m1"));
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn prompt_reply_is_chunked_and_qq_sequence_increments() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Qqbot, 5);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    let mut msg = dm(ChannelKind::Qqbot, "user-1", "inbound-1", "long-text");
    msg.reply_context = Some(ReplyContext::Qqbot {
        msg_id: "qq-msg-9".into(),
        msg_seq: 77,
    });
    tx.send(msg).await.unwrap();

    wait_until(|| channel.sent.lock().unwrap().len() == 4).await;
    finish_router(token, handle).await;

    let sent = channel.sent.lock().unwrap();
    let texts: Vec<&str> = sent.iter().map(|m| m.text.as_str()).collect();
    assert_eq!(texts, vec!["12345", "67890", "ABCDE", "F"]);
    for (index, message) in sent.iter().enumerate() {
        match &message.reply_context {
            ReplyContext::Qqbot { msg_id, msg_seq } => {
                assert_eq!(msg_id, "qq-msg-9");
                assert_eq!(*msg_seq, (index + 1) as u32);
            }
            _ => panic!("expected qqbot reply context"),
        }
        assert_eq!(message.chat.chat_id, "user-1");
    }
}

#[tokio::test]
async fn qq_excess_chunks_switch_to_proactive_delivery() {
    for (chat_type, limit) in [(ChatType::Dm, 4), (ChatType::Group, 5)] {
        let ch = FakeChannel::new(ChannelKind::Qqbot, 1);
        let channel: Arc<dyn Channel> = ch.clone();
        let mut message = dm(ch.kind(), "abc", "id", "text");
        message.chat.chat_type = chat_type;
        assert!(
            deliver_text(
                &channel,
                &message.chat,
                &reply_base_for(&message),
                "1234567",
                &CancellationToken::new()
            )
            .await
        );
        for (i, m) in ch.sent.lock().unwrap().iter().enumerate() {
            if i < limit {
                assert!(
                    matches!(m.reply_context,ReplyContext::Qqbot{msg_seq,..} if msg_seq==i as u32+1)
                );
            } else {
                assert!(matches!(m.reply_context, ReplyContext::Proactive));
            }
        }
    }
}

#[tokio::test]
async fn qq_missing_context_derives_msg_id_from_inbound() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Qqbot, "user-1", "inbound-42", "hi").await;
    wait_until(|| channel.texts() == vec!["echo:hi".to_string()]).await;
    finish_router(token, handle).await;

    let sent = channel.sent.lock().unwrap();
    match &sent[0].reply_context {
        ReplyContext::Qqbot { msg_id, msg_seq } => {
            assert_eq!(msg_id, "inbound-42");
            assert_eq!(*msg_seq, 1);
        }
        _ => panic!("expected qqbot reply context"),
    }
}

#[tokio::test]
async fn weixin_reply_reuses_context_token_and_missing_token_is_none() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 4);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    let mut first = dm(ChannelKind::Weixin, "peer-1", "w1", "long-text");
    // Fake worker returns a fixed long text for "long-text" prompts.
    first.reply_context = Some(ReplyContext::Weixin {
        run_id: None,
        context_token: Some("ctx-123".into()),
    });
    tx.send(first).await.unwrap();
    wait_until(|| channel.sent.lock().unwrap().len() == 4).await;

    send_dm(&tx, ChannelKind::Weixin, "peer-1", "w2", "hi").await;
    wait_until(|| channel.sent.lock().unwrap().len() == 6).await;
    finish_router(token, handle).await;

    let sent = channel.sent.lock().unwrap();
    for message in &sent[..4] {
        match &message.reply_context {
            ReplyContext::Weixin { context_token, .. } => {
                assert_eq!(context_token.as_deref(), Some("ctx-123"));
            }
            _ => panic!("expected weixin reply context"),
        }
    }
    let text: String = sent[..4].iter().map(|m| m.text.as_str()).collect();
    assert_eq!(text, "1234567890ABCDEF");
    for message in &sent[4..] {
        match &message.reply_context {
            ReplyContext::Weixin { context_token, .. } => {
                assert_eq!(context_token, &None);
            }
            _ => panic!("expected weixin reply context"),
        }
    }
}

#[tokio::test]
async fn allowlist_empty_text_and_unmatched_messages_are_dropped() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    config.channels.weixin.allow_from = Some(vec!["friend".into()]);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);

    send_dm(&tx, ChannelKind::Weixin, "stranger", "m1", "hello").await;
    send_dm(&tx, ChannelKind::Weixin, "friend", "m2", "   ").await;
    send_dm(&tx, ChannelKind::Weixin, "friend", "m3", "hello").await;
    wait_until(|| channel.any_text_containing("echo:hello")).await;
    assert_eq!(worker.started_texts(), ["hello"]);
    assert_eq!(channel.texts(), ["echo:hello"]);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn empty_allowlist_denies_everyone() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let mut config = router_config();
    config.channels.weixin.allow_from = Some(Vec::new());
    denied_before_barrier(config, worker, channel, ChannelKind::Qqbot).await;
}

#[tokio::test]
async fn unmatched_message_without_any_default_is_dropped() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
    let mut config = router_config();
    config.default_agent = None;
    config.channels.weixin.default_agent = Some("a1".into());
    denied_before_barrier(config, worker, channel, ChannelKind::Weixin).await;
}

// Both channels map to one FIFO if admitted. A delivered control
// message proves the router has already processed the earlier input.
async fn denied_before_barrier(
    mut config: Config,
    worker: Arc<FakeWorker>,
    channel: Arc<FakeChannel>,
    other: ChannelKind,
) {
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let control = FakeChannel::new(other, 100);
    let (tx, token, handle) = spawn_router(
        config,
        pool_with(&worker),
        vec![channel.clone(), control.clone()],
    );
    send_dm(&tx, channel.kind(), "friend", "m1", "hello").await;
    send_dm(&tx, other, "friend", "m2", "barrier").await;
    wait_until(|| control.any_text_containing("echo:barrier")).await;
    assert_eq!(worker.started_texts(), ["barrier"]);
    assert!(channel.texts().is_empty());
    finish_router(token, handle).await;
}

#[tokio::test]
async fn duplicate_inbound_ids_are_dropped_per_channel() {
    let worker = FakeWorker::new(false);
    let wx = FakeChannel::new(ChannelKind::Weixin, 100);
    let qq = FakeChannel::new(ChannelKind::Qqbot, 100);
    let (tx, token, handle) = spawn_router(
        router_config(),
        pool_with(&worker),
        vec![Arc::clone(&wx), Arc::clone(&qq)],
    );

    send_dm(&tx, ChannelKind::Weixin, "peer", "same-id", "hi-wx").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "same-id", "dup-wx").await;
    // Same msg_id on the other channel is a different message.
    send_dm(&tx, ChannelKind::Qqbot, "peer", "same-id", "hi-qq").await;

    send_dm(&tx, ChannelKind::Weixin, "peer", "next", "barrier").await;
    wait_until(|| wx.any_text_containing("echo:barrier") && !qq.texts().is_empty()).await;
    assert_eq!(wx.texts(), ["echo:hi-wx", "echo:barrier"]);
    assert_eq!(qq.texts(), ["echo:hi-qq"]);
    assert_eq!(worker.started_texts().len(), 3);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn same_key_is_fifo_while_other_chats_advance() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    // Group chat: two different peers share the same queue.
    let first = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "grp",
        "alice",
        "m1",
        "block first",
    );
    tx.send(first).await.unwrap();
    wait_until(|| worker.started_texts().len() == 1).await;

    let second = inbound(
        ChannelKind::Weixin,
        ChatType::Group,
        "grp",
        "bob",
        "m2",
        "second",
    );
    tx.send(second).await.unwrap();
    send_dm(&tx, ChannelKind::Weixin, "other-chat", "m3", "other").await;

    // The other chat completes while the group queue is still blocked,
    // and the group's second message has not started.
    wait_until(|| channel.any_text_containing("echo:other")).await;
    assert_eq!(worker.started_texts(), vec!["block first", "other"]);

    worker.gate.notify_one();
    wait_until(|| channel.texts_for_chat("grp").len() == 2).await;
    assert_eq!(
        channel.texts_for_chat("grp"),
        vec!["echo:block first", "echo:second"]
    );
    finish_router(token, handle).await;
}

#[tokio::test]
async fn new_session_waits_for_the_fifo_barrier() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "/new").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m3", "/status").await;
    wait_until(|| channel.texts().concat().contains("waiting: 1")).await;
    assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);

    worker.gate.notify_one();
    wait_until(|| channel.any_text_containing("sess-1")).await;
    assert_eq!(worker.new_calls.load(Ordering::SeqCst), 1);
    assert!(channel.any_text_containing("new session"));
    finish_router(token, handle).await;
}

#[tokio::test]
async fn new_session_failure_is_reported_as_an_error_reply() {
    let worker = FakeWorker::new(true);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "/new").await;
    wait_until(|| channel.any_text_containing("error:")).await;
    assert!(channel.any_text_containing("failed to start new session"));
    finish_router(token, handle).await;
}

#[tokio::test]
async fn stop_bypasses_fifo_cancels_only_current_and_keeps_queue() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "after-stop").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m3", "/stop").await;

    wait_until(|| channel.any_text_containing("cancelled current turn")).await;
    // The queued job behind the cancelled prompt still runs.
    wait_until(|| channel.any_text_containing("echo:after-stop")).await;
    assert!(!channel.any_text_containing("echo:block first"));
    assert_eq!(*channel.typing.lock().unwrap(), [true, false, true, false]);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn status_bypasses_fifo_and_reports_queue_state() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "waiting-msg").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m3", "  /status  ").await;

    wait_until(|| channel.any_text_containing("agent: a1")).await;
    let status = channel
        .texts()
        .into_iter()
        .find(|text| text.contains("agent: a1"))
        .unwrap();
    assert!(status.contains("phase: ready"), "{status}");
    assert!(status.contains("pid: 4242"), "{status}");
    assert!(status.contains("uptime: 7s"), "{status}");
    assert!(status.contains("session: sess-live"), "{status}");
    assert!(status.contains("active: true"), "{status}");
    assert!(status.contains("waiting: 1"), "{status}");

    worker.gate.notify_one();
    wait_until(|| channel.any_text_containing("echo:waiting-msg")).await;
    finish_router(token, handle).await;
}

#[tokio::test]
async fn stop_and_status_when_idle() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "/stop").await;
    wait_until(|| channel.any_text_containing("nothing to cancel")).await;

    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "/status").await;
    wait_until(|| channel.any_text_containing("agent: a1")).await;
    let status = channel
        .texts()
        .into_iter()
        .find(|text| text.contains("agent: a1"))
        .unwrap();
    assert!(status.contains("active: false"), "{status}");
    assert!(status.contains("waiting: 0"), "{status}");
    finish_router(token, handle).await;
}

#[tokio::test]
async fn queue_overflow_replies_busy_and_drops_the_message() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);

    send_dm(&tx, ChannelKind::Weixin, "peer", "m-block", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    for i in 0..32 {
        tx.send(dm(
            ChannelKind::Weixin,
            "peer",
            &format!("m-q{i}"),
            &format!("queued-{i}"),
        ))
        .await
        .unwrap();
    }
    send_dm(&tx, ChannelKind::Weixin, "peer", "m-overflow", "overflow").await;
    wait_until(|| channel.any_text_containing("busy")).await;
    assert_eq!(worker.started_texts(), vec!["block first"]);

    worker.gate.notify_one();
    wait_until(|| channel.any_text_containing("queued-31")).await;
    let queued = worker.started_texts();
    assert_eq!(queued.len(), 5);
    assert_eq!(
        queued[1..].join("\n"),
        (0..32)
            .map(|i| format!("queued-{i}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(!worker.started_texts().iter().any(|t| t == "overflow"));
    finish_router(token, handle).await;
}

#[tokio::test]
async fn worker_error_is_replied_and_queue_advances() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "boom").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "ok-after").await;
    wait_until(|| channel.texts().len() == 2).await;
    let texts = channel.texts();
    assert!(texts[0].starts_with("error:"), "{texts:?}");
    assert!(texts[0].contains("worker exploded"), "{texts:?}");
    assert_eq!(texts[1], "echo:ok-after");
    assert_eq!(*channel.typing.lock().unwrap(), [true, false, true, false]);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn outbox_partial_delivery_replays_full_text_with_new_context() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let kind = ChannelKind::Qqbot;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 8);
    channel.fail_at.store(2, Ordering::SeqCst);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "owner", "1", "long-text").await;
    send_dm(&tx, kind, "owner", "2", "ok").await;
    wait_until(|| channel.any_text_containing("echo:ok")).await;
    send_dm(&tx, kind, "owner", "3", "/last").await;
    send_dm(&tx, kind, "owner", "4", "/help").await;
    wait_until(|| channel.any_text_containing("/help")).await;
    finish_router(token, handle).await;
    let sent = channel.sent.lock().unwrap();
    assert_eq!(sent[0].text, "12345678");
    let replay: Vec<_> = sent
        .iter()
        .skip_while(
            |m| !matches!(&m.reply_context, ReplyContext::Qqbot { msg_id, .. } if msg_id == "3"),
        )
        .take_while(
            |m| !matches!(&m.reply_context, ReplyContext::Qqbot { msg_id, .. } if msg_id == "4"),
        )
        .collect();
    assert!(replay.len() > 4);
    for (i, m) in replay.iter().enumerate() {
        if i < 4 {
            assert!(
                matches!(&m.reply_context, ReplyContext::Qqbot { msg_id, msg_seq } if msg_id == "3" && *msg_seq == i as u32 + 1)
            );
        } else {
            assert!(matches!(m.reply_context, ReplyContext::Proactive));
        }
    }
    let text: String = replay.iter().map(|m| m.text.as_str()).collect();
    assert!(
        text.contains("重复") && text.contains("1234567890ABCDEF"),
        "{text}"
    );
}

#[tokio::test]
async fn outbox_last_after_restart_is_local_scoped_and_retryable() {
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
        cfg.channels.weixin.allow_from = Some(vec!["owner".into(), "other".into()]);
        cfg
    };
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 500);
    channel.set_fail_remaining(1);
    let (tx, token, handle) = spawn_router(config(), pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "owner", "1", "answer\nMEDIA:/private/file").await;
    send_dm(&tx, kind, "owner", "2", "next").await;
    wait_until(|| channel.any_text_containing("echo:next")).await;
    finish_router(token, handle).await;

    let channel = FakeChannel::new(kind, 500);
    let (tx, token, handle) = spawn_router(config(), pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "owner", "3", "block").await;
    wait_until(|| worker.started_texts().len() == 3).await;
    for message in [
        dm(kind, "denied", "4", "/last"),
        inbound(kind, ChatType::Group, "owner", "owner", "4", "/last"),
        inbound(kind, ChatType::Dm, "owner", "other", "5", "/last"),
        inbound(kind, ChatType::Dm, "other", "owner", "6", "/last"),
        dm(kind, "owner", "7", "/last x"),
        dm(kind, "owner", "7", "/last"),
        dm(kind, "owner", "8", "/status"),
    ] {
        tx.send(message).await.unwrap();
    }
    wait_until(|| channel.texts().len() >= 5).await;
    let replies = channel
        .sent
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.chat.chat_type == ChatType::Dm && m.chat.chat_id == "owner")
        .map(|m| m.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(channel.texts().len(), 5);
    assert!(channel.any_text_containing("私聊"));
    assert_eq!(replies.len(), 3);
    assert!(replies[0].contains("没有"));
    assert!(replies[1].contains("/last"));
    assert!(replies[2].contains("waiting: 0"));
    assert!(!channel.any_text_containing("answer"));
    channel.set_fail_remaining(1);
    for id in ["9", "10", "11"] {
        send_dm(&tx, kind, "owner", id, " /last\n").await;
    }
    wait_until(|| channel.texts().len() == 7).await;
    let replies = channel.texts();
    assert!(replies[5].contains("echo:answer") && replies[5].contains("附件"));
    assert!(!replies[6].contains("answer"));
    assert!(channel.media.lock().unwrap().is_empty());
    assert_eq!(worker.started_texts().len(), 3);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn failed_outbox_save_still_allows_the_owner_to_recover_the_dated_disk_copy() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let path = dir.path().join("outbox.json");
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
    let (tx, token, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    channel.set_fail_remaining(1);
    send_dm(&tx, channel.kind(), "alice", "0", "already-saved").await;
    wait_until(|| path.is_file()).await;
    let original: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let saved = scheduler::display(original[0]["created"].as_u64().unwrap(), "UTC");
    let outage = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DiskFull);
    channel.set_fail_remaining(1);
    send_dm(&tx, channel.kind(), "alice", "1", "undelivered").await;
    wait_until(|| outage.writes() == 1).await;
    send_dm(&tx, channel.kind(), "alice", "2", "next").await;
    wait_until(|| channel.any_text_containing("echo:next")).await;
    drop(outage);
    send_dm(&tx, channel.kind(), "alice", "3", "/last").await;
    wait_until(|| channel.texts().len() >= 2).await;
    assert!(
        channel.any_text_containing("echo:already-saved") && channel.any_text_containing(&saved),
        "{:?}",
        channel.texts()
    );
    assert!(!channel.any_text_containing("undelivered"));
    send_dm(&tx, channel.kind(), "bob", "4", "/last").await;
    wait_until(|| !channel.texts_for_chat("bob").is_empty()).await;
    assert_eq!(channel.texts_for_chat("bob"), ["没有可补领的回复。"]);
    finish_router(token, task).await;
}

#[tokio::test]
async fn outbox_clear_failure_warns_with_a_new_sequence_and_keeps_the_reply_available() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let path = dir.path().join("outbox.json");
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Qqbot, 2000);
    let (tx, token, task) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    channel.set_fail_remaining(1);
    send_dm(&tx, channel.kind(), "alice", "1", "recover").await;
    wait_until(|| path.is_file()).await;
    let outage = crate::storage_faults::inject(&path, crate::storage_faults::Fault::Denied);
    send_dm(&tx, channel.kind(), "alice", "2", "/last").await;
    send_dm(&tx, channel.kind(), "alice", "3", "/help").await;
    wait_until(|| channel.any_text_containing("/help")).await;
    assert!(channel.texts()[0].contains("echo:recover"));
    assert!(
        channel.texts()[1].contains("这条可能会再次补领"),
        "{:?}",
        channel.texts()
    );
    assert!(matches!(&channel.sent.lock().unwrap()[1].reply_context,
            ReplyContext::Qqbot { msg_id, msg_seq: 2 } if msg_id == "2"));
    drop(outage);
    send_dm(&tx, channel.kind(), "alice", "4", "/last").await;
    wait_until(|| std::fs::read_to_string(&path).unwrap() == "[]").await;
    assert!(channel.texts()[3].contains("echo:recover"));
    assert_eq!(std::fs::read_to_string(path).unwrap(), "[]");
    finish_router(token, task).await;
}

#[tokio::test]
async fn outbox_records_failed_dm_without_media_or_reply_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 100);
    channel.set_fail_remaining(1);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    let mut msg = inbound(
        kind,
        ChatType::Dm,
        "original",
        "owner",
        "1",
        "answer\n见 /private/file\nMEDIA:/private/file",
    );
    msg.reply_context = Some(ReplyContext::Weixin {
        run_id: None,
        context_token: Some("secret".into()),
    });
    tx.send(msg).await.unwrap();
    send_dm(&tx, kind, "owner", "2", "next").await;
    wait_until(|| channel.any_text_containing("echo:next")).await;
    finish_router(token, handle).await;
    let path = dir.path().join("outbox.json");
    let data = std::fs::read_to_string(&path).unwrap();
    for expected in ["original", "owner", "echo:answer"] {
        assert!(data.contains(expected));
    }
    for excluded in ["secret", "/private", "MEDIA:", "echo:next"] {
        assert!(!data.contains(excluded));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
}

#[tokio::test]
async fn delivery_failure_stops_chunks_and_advances_queue() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.state_dir = dir.path().into();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    channel.set_fail_remaining(1);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "first").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "second").await;

    wait_until(|| channel.texts() == vec!["echo:second".to_string()]).await;
    assert_eq!(worker.started_texts(), vec!["first", "second"]);
    // Exactly one failed attempt plus the successful second delivery.
    assert_eq!(channel.attempts.load(Ordering::SeqCst), 2);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn missing_worker_reports_error_and_unavailable_status() {
    let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
    let (tx, token, handle) =
        spawn_router(router_config(), HashMap::new(), vec![Arc::clone(&channel)]);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "hello").await;
    wait_until(|| channel.any_text_containing("unavailable")).await;

    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "/status").await;
    wait_until(|| channel.any_text_containing("phase: unavailable")).await;
    finish_router(token, handle).await;
}

#[tokio::test]
async fn unknown_slash_text_is_an_ordinary_prompt() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "/hello").await;
    send_dm(&tx, ChannelKind::Weixin, "peer", "m2", "/compact please").await;
    wait_until(|| channel.texts().len() == 2).await;
    assert_eq!(channel.texts(), vec!["echo:/hello", "echo:/compact please"]);
    assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn shutdown_joins_tasks_blocked_in_a_prompt() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    // Cancellation must abandon the blocked prompt and join the task.
    finish_router(token, handle).await;
}

#[tokio::test]
async fn replies_keep_the_conclusion_and_full_returns_the_rest() {
    const HINT: &str = "\n（已省略过程输出，发送 /full 查看全文）";
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 4000);
    let (tx, token, handle) = spawn_default(&worker, &channel);
    let mut sent = 0;
    for (peer, text, expected) in [
        ("a", "/full", "没有可查看的全文".to_owned()),
        // Nothing was left out, so there is no hint.
        ("a", "steps:only", "only".into()),
        // Compare each skipped part, not their total, using trimmed Unicode length.
        ("a", "steps:look|fix|done", "done".into()),
        ("a", "/full", "look\nfix\ndone".into()),
        ("a", "steps:  甲乙丙  |done", "done".into()),
        ("a", "steps:one|second|done", format!("done{HINT}")),
        // A tail without words falls back to the last step that has some.
        ("a", "steps:look|answer| \n", "answer".into()),
        // Another chat cannot read it, and plain replies do not replace it.
        ("b", "/full", "没有可查看的全文".into()),
        ("a", "plain", "echo:plain".into()),
        ("a", "/full", "look\nanswer".into()),
        // Cut off before a conclusion: keep everything.
        ("a", "partial:look\nfix", "look\nfix".into()),
    ] {
        sent += 1;
        send_dm(&tx, kind, peer, &format!("m{sent}"), text).await;
        wait_until(|| channel.texts().len() == sent).await;
        let reply = channel.texts().pop().unwrap();
        if expected.starts_with("没有") {
            assert!(reply.starts_with(&expected), "{text}: {reply}");
        } else {
            assert_eq!(reply.trim(), expected, "{text}");
        }
    }
    finish_router(token, handle).await;

    let mut config = router_config();
    config.agents[0].reply_mode = crate::config::ReplyMode::All;
    let channel = FakeChannel::new(kind, 4000);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    send_dm(&tx, kind, "a", "m1", "steps:look|fix|done").await;
    wait_until(|| channel.texts() == ["look\nfix\ndone"]).await;
    finish_router(token, handle).await;
}

#[tokio::test]
async fn files_from_earlier_steps_are_sent_with_the_conclusion() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("chart.png"), "png").unwrap();
    let mut config = router_config();
    config.agents[0].home_dir = home.path().into();
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 4000);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
    let text = "steps:draw\nMEDIA:chart.png|done";
    send_dm(&tx, ChannelKind::Weixin, "a", "m1", text).await;
    wait_until(|| !channel.media.lock().unwrap().is_empty()).await;
    let texts = channel.texts().join("\n");
    assert_eq!(texts, "done");
    send_dm(&tx, ChannelKind::Weixin, "a", "m2", "/full").await;
    wait_until(|| channel.texts().iter().any(|t| t == "draw\ndone")).await;
    finish_router(token, handle).await;
}

#[tokio::test]
async fn full_reads_the_shortened_reply_ahead_of_it_in_delivery_order() {
    let kind = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(kind, 4000);
    let (started, resume) = (CancellationToken::new(), CancellationToken::new());
    *channel.hold.lock().unwrap() = Some((started.clone(), resume.clone()));
    let (tx, token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, kind, "a", "1", "/whoami").await;
    tokio::time::timeout(Duration::from_secs(2), started.cancelled())
        .await
        .unwrap();
    send_dm(&tx, kind, "a", "2", "steps:before|done").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    send_dm(&tx, kind, "a", "3", "/full").await;
    send_dm(&tx, kind, "b", "4", "/whoami").await;
    wait_until(|| !channel.texts_for_chat("b").is_empty()).await;
    resume.cancel();
    wait_until(|| channel.texts_for_chat("a").len() == 3).await;
    let replies = channel.texts_for_chat("a");
    assert_eq!(replies[2], "before\ndone");
    finish_router(token, handle).await;
}

#[tokio::test]
async fn media_failures_skip_only_local_files_and_count_qq_warning() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("ok.png"), "png").unwrap();
    std::fs::create_dir(home.path().join("dir")).unwrap();
    std::fs::File::create(home.path().join("large.txt"))
        .unwrap()
        .set_len(26 * 1024 * 1024)
        .unwrap();
    let kind = ChannelKind::Qqbot;
    let ch = FakeChannel::new(kind, 4000);
    let channel: Arc<dyn Channel> = ch.clone();
    let msg = dm(kind, "a", "id", "prompt");
    let base = reply_base_for(&msg);
    let seq = AtomicUsize::new(1);
    let (text, paths) = crate::media::extract(
        "done\nMEDIA:dir/no\u{202e} file\nMEDIA:../outside.pdf\nMEDIA:large.txt\nMEDIA:dir\nMEDIA:ok.png",
        home.path(),
    );
    assert!(
        !deliver(
            &channel,
            &msg.chat,
            &base,
            &text,
            paths,
            &seq,
            &CancellationToken::new()
        )
        .await
    );
    let files = ch.media.lock().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].0, home.path().join("ok.png"));
    assert!(matches!(files[0].1, ReplyContext::Qqbot { msg_seq: 3, .. }));
    let sent = ch.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    let notice = &sent[1].text;
    for name in ["未发送", "no", "file", "outside.pdf", "large.txt", "dir"] {
        assert!(notice.contains(name), "{notice}");
    }
    assert!(!notice.contains(['/', '\\', '\u{202e}']) && !notice.contains("ok.png"));
    assert!(matches!(
        sent[1].reply_context,
        ReplyContext::Qqbot { msg_seq: 4, .. }
    ));
    assert_eq!(seq.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn media_unknown_receipt_is_not_retried_and_last_only_recovers_text() {
    let home = tempfile::tempdir().unwrap();
    for name in ["unknown.bin", "ok.png"] {
        std::fs::write(home.path().join(name), "bytes").unwrap();
    }
    let mut config = router_config();
    config.agents[0].home_dir = home.path().into();
    config.state_dir = home.path().join("state");
    std::fs::create_dir(&config.state_dir).unwrap();
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(ChannelKind::Weixin, 4000);
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
    send_dm(
        &tx,
        ch.kind(),
        "me",
        "1",
        "steps:checking|result\nMEDIA:unknown.bin\nMEDIA:ok.png",
    )
    .await;
    send_dm(&tx, ch.kind(), "me", "2", "/model").await;
    wait_until(|| ch.any_text_containing("current model:") || ch.any_text_containing("error:"))
        .await;
    let replies = ch.texts();
    assert!(
        replies
            .iter()
            .any(|s| s.contains("无法确认") && s.contains("unknown.bin") && !s.contains("未发送")),
        "{replies:?}"
    );
    send_dm(&tx, ch.kind(), "me", "3", "/last").await;
    wait_until(|| ch.any_text_containing("补领")).await;
    let last = ch.texts().pop().unwrap();
    assert!(
        last.contains("result")
            && last.contains("附件")
            && !last.contains("unknown.bin")
            && !last.contains("checking"),
        "{last}"
    );
    assert_eq!(ch.media.lock().unwrap().len(), 2);
    finish_router(token, handle).await;
}

#[test]
fn full_replies_are_bounded_and_keep_the_newest() {
    let saved = local::FullReplies::default();
    let key = |n: usize| chat(ChannelKind::Weixin, ChatType::Dm, &n.to_string());
    for n in 0..40 {
        saved.save(&key(n), format!("{n}"));
    }
    assert!(saved.get(&key(7)).is_none());
    assert_eq!(saved.get(&key(8)).as_deref(), Some("8"));
    saved.save(&key(8), "长".repeat(64 * 1024));
    let text = saved.get(&key(8)).unwrap();
    assert!(text.len() <= 64 * 1024 && text.ends_with("（已截断）"));
    assert!(saved.get(&key(9)).is_some());
}

#[tokio::test]
async fn inbound_closure_joins_tasks_blocked_in_a_prompt() {
    let worker = FakeWorker::new(false);
    let channel = FakeChannel::new(ChannelKind::Weixin, 100);
    let (tx, _token, handle) = spawn_default(&worker, &channel);
    send_dm(&tx, ChannelKind::Weixin, "peer", "m1", "block first").await;
    wait_until(|| worker.started_texts().len() == 1).await;
    // Closing the inbound channel ends the router loop; queue tasks
    // blocked in a prompt must be cancelled and joined, not hang.
    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("router should stop promptly when inbound closes")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn build_rejects_duplicate_channel_kinds() {
    let worker = FakeWorker::new(false);
    let first: Arc<dyn Channel> = FakeChannel::new(ChannelKind::Weixin, 100) as Arc<dyn Channel>;
    let second: Arc<dyn Channel> = FakeChannel::new(ChannelKind::Weixin, 100) as Arc<dyn Channel>;
    let pool: Arc<dyn WorkerPool> = Arc::new(FakePool {
        map: pool_with(&worker),
    });
    let err = build(Arc::new(router_config()), pool, vec![first, second])
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("duplicate"), "{err:#}");
}

// ---- private queue management and progress -----------------------------
#[tokio::test(start_paused = true)]
async fn queue_private_view_uses_original_chat_and_sender() {
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(ChannelKind::Qqbot, 2000);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
    let k = ch.kind();
    send_dm(&tx, k, "me", "1", "block secret").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    tokio::time::advance(Duration::from_secs(12)).await;
    for msg in [
        dm(k, "me", "2", "我的待办\n第二行"),
        inbound(k, ChatType::Dm, "me", "other", "3", "secret sender"),
        inbound(k, ChatType::Dm, "else", "me", "4", "secret chat"),
        dm(k, "me", "5", "/new"),
        dm(k, "me", "6", " /queue "),
        dm(k, "other", "7", "/queue"),
        inbound(k, ChatType::Group, "room", "me", "8", "/queue"),
        dm(k, "me", "9", "/status"),
    ] {
        tx.send(msg).await.unwrap();
    }
    wait_until(|| ch.any_text_containing("waiting:")).await;
    let replies = ch.texts();
    assert_eq!(replies.len(), 4, "{replies:?}");
    assert!(replies[0].contains("已运行 12 秒"));
    assert!(replies[0].contains("排队 2"));
    assert!(replies[0].contains("我的待办 第二行"));
    assert!(replies[0].contains("/new"));
    assert!(!replies[0].contains("secret"));
    assert!(!replies[1].contains("已运行"));
    assert!(replies[1].contains("排队 0"));
    assert!(replies[2].contains("私聊"));
    assert!(replies[3].contains("waiting: 4"));
    finish_router(token, handle).await;
}

#[tokio::test]
async fn queue_clear_frees_capacity_preserving_active_and_foreign_fifo() {
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(ChannelKind::Weixin, 2000);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
    let k = ch.kind();
    send_dm(&tx, k, "me", "start", "block").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    for msg in [
        dm(k, "me", "new", "/new"),
        inbound(k, ChatType::Dm, "me", "other", "a", "keep sender"),
        dm(k, "me", "model", "/model test"),
        inbound(k, ChatType::Dm, "else", "me", "b", "keep chat"),
    ] {
        tx.send(msg).await.unwrap();
    }
    for i in 4..QUEUE_WAITING_CAPACITY {
        send_dm(&tx, k, "me", &i.to_string(), "drop").await;
    }
    for msg in [
        inbound(k, ChatType::Group, "room", "me", "g", "/q clear"),
        dm(k, "me", "clear", "/q clear"),
        dm(k, "me", "after", "accepted"),
        dm(k, "me", "clear", "/queue clear"),
        dm(k, "me", "status", "/status"),
    ] {
        tx.send(msg).await.unwrap();
    }
    wait_until(|| ch.any_text_containing("waiting:")).await;
    assert!(ch.any_text_containing("已清理 30"), "{:?}", ch.texts());
    assert!(ch.any_text_containing("waiting: 3"));
    assert!(!ch.any_text_containing("busy"));
    assert_eq!(worker.started_texts(), ["block"]);
    worker.gate.notify_one();
    wait_until(|| ch.any_text_containing("echo:accepted")).await;
    assert_eq!(
        worker.started_texts(),
        ["block", "keep sender", "keep chat", "accepted"]
    );
    assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);
    finish_router(token, handle).await;
}

#[tokio::test]
async fn status_reports_failed_local_delivery_without_disclosing_another_chat() {
    let ch = FakeChannel::new(ChannelKind::Weixin, 4000);
    ch.set_fail_remaining(1);
    let (tx, stop, task) = spawn_default(&FakeWorker::new(false), &ch);
    send_dm(&tx, ch.kind, "private-name", "1", "/whoami").await;
    wait_until(|| ch.attempts.load(Ordering::Relaxed) == 1).await;
    send_dm(&tx, ch.kind, "other", "2", "/status").await;
    wait_until(|| ch.any_text_containing("channels:")).await;
    assert!(
        ch.any_text_containing("本地回复未送达") && !ch.any_text_containing("private-name"),
        "{:?}",
        ch.texts()
    );
    finish_router(stop, task).await;
}

#[tokio::test]
async fn failed_inbox_cleanup_is_visible_until_the_next_success() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.agents[0].home_dir = dir.path().to_owned();
    config.agents[0].inbox_retention_days = 1;
    let path = dir.path().join(".inbox");
    std::fs::write(&path, "obstruction").unwrap();
    let ch = FakeChannel::new(ChannelKind::Weixin, 4000);
    let (tx, stop, task) =
        spawn_router(config, pool_with(&FakeWorker::new(false)), vec![ch.clone()]);
    let expect_warning = |expected: bool| {
        let tx = tx.clone();
        let ch = ch.clone();
        async move {
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                let count = ch.texts().len();
                send_dm(&tx, ch.kind, "me", &count.to_string(), "/status").await;
                wait_until(|| ch.texts().len() > count).await;
                if ch.texts().last().unwrap().contains(".inbox 清理失败") == expected {
                    break;
                }
                assert!(Instant::now() < deadline);
            }
        }
    };
    expect_warning(true).await;
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let expired = path.join("expired");
    std::fs::File::create(&expired)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(90000))
        .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(86401)).await;
    tokio::time::resume();
    wait_until(|| !expired.exists()).await;
    expect_warning(false).await;
    finish_router(stop, task).await;
}

#[tokio::test]
async fn inbox_retention_runs_at_startup_and_daily() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = router_config();
    config.agents[0].home_dir = dir.path().to_owned();
    config.agents[0].inbox_retention_days = 1;
    let path = dir.path().join(".inbox/old");
    std::fs::create_dir(path.parent().unwrap()).unwrap();
    let age = || {
        std::fs::File::create(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(90000))
            .unwrap()
    };
    age();
    let (_tx, token, handle) = spawn_router(
        config,
        pool_with(&FakeWorker::new(false)),
        vec![FakeChannel::new(ChannelKind::Weixin, 100)],
    );
    wait_until(|| !path.exists()).await;
    age();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(86401)).await;
    tokio::time::resume();
    wait_until(|| !path.exists()).await;
    finish_router(token, handle).await;
}

#[tokio::test(start_paused = true)]
async fn typing_refreshes_weixin_every_five_seconds_and_never_repeats_on_qq() {
    for kind in [ChannelKind::Weixin, ChannelKind::Qqbot] {
        let worker = FakeWorker::new(false);
        let ch = FakeChannel::new(kind, 2000);
        let (tx, token, handle) = spawn_default(&worker, &ch);
        send_dm(&tx, kind, "me", "1", "block").await;
        wait_until(|| !worker.started_texts().is_empty()).await;
        assert_eq!(*ch.typing.lock().unwrap(), [true]);
        for i in 1..=3 {
            tokio::time::advance(Duration::from_secs(5)).await;
            tokio::task::yield_now().await;
            let expected = if kind == ChannelKind::Weixin {
                i + 1
            } else {
                1
            };
            assert_eq!(ch.typing.lock().unwrap().len(), expected);
        }
        send_dm(&tx, kind, "me", "2", "/status").await;
        wait_until(|| ch.any_text_containing("active: true")).await;
        assert!(ch.any_text_containing("turn: 15s"), "{:?}", ch.texts());
        assert!(!ch.any_text_containing("usage:") && !ch.any_text_containing("plan:"));
        worker.gate.notify_one();
        wait_until(|| ch.any_text_containing("echo:block")).await;
        tokio::time::advance(Duration::from_secs(75)).await;
        tokio::task::yield_now().await;
        let typed = ch.typing.lock().unwrap().clone();
        assert!(!typed.last().unwrap());
        assert_eq!(typed.len(), if kind == ChannelKind::Weixin { 5 } else { 2 });
        finish_router(token, handle).await;
    }
}

#[tokio::test(start_paused = true)]
async fn queue_progress_once_private_proactive_preserves_reply() {
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(ChannelKind::Qqbot, 2000);
    let mut config = router_config();
    config.agents[0].session_scope = crate::config::SessionScope::Shared;
    let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
    let k = ch.kind();
    send_dm(&tx, k, "me", "1", "block secret").await;
    wait_until(|| !worker.started_texts().is_empty()).await;
    send_dm(&tx, k, "me", "2", "secret followup").await;
    send_dm(&tx, k, "other", "3", "foreign").await;
    tokio::time::advance(Duration::from_secs(59)).await;
    tokio::task::yield_now().await;
    assert!(ch.texts().is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    {
        let sent = ch.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].chat.chat_id, "me");
        assert!(matches!(sent[0].reply_context, ReplyContext::Proactive));
        let text = &sent[0].text;
        assert!(text.contains("60 秒") && text.contains("排队 1") && text.contains("/stop"));
        assert!(!text.contains("secret") && !text.contains("foreign"));
    }
    tokio::time::advance(Duration::from_secs(120)).await;
    worker.gate.notify_one();
    wait_until(|| ch.any_text_containing("echo:foreign")).await;
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::task::yield_now().await;
    assert_eq!(ch.texts().len(), 4);
    assert!(matches!(&ch.sent.lock().unwrap()[1].reply_context,
            ReplyContext::Qqbot { msg_id, msg_seq: 1 } if msg_id == "1"));
    finish_router(token, handle).await;
}

#[tokio::test]
async fn command_migration_preserves_queue_and_refuses_ambiguous_operations() {
    let worker = FakeWorker::new(false);
    let k = ChannelKind::Qqbot;
    let ch = FakeChannel::new(k, 4000);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    send_dm(&tx, k, "me", "0", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;
    for (i, text) in [
        "queued",
        "/clear",
        "/new title",
        "/reset first",
        "/cron remove 1",
        "/cron list",
        "/q list",
        "/reset",
        "/compact",
        "/status",
    ]
    .iter()
    .enumerate()
    {
        send_dm(&tx, k, "me", &format!("c{i}"), text).await;
    }
    wait_until(|| ch.any_text_containing("waiting:")).await;
    let replies = ch.texts();
    assert!(replies[0].contains("/queue clear") && replies[0].contains("/new"));
    assert!(replies[1..3].iter().all(|s| s.contains("用法")));
    assert!(replies[3].contains("不支持"));
    assert!(replies[4].contains("no scheduled jobs"));
    assert!(replies[5].contains("1. queued"));
    assert!(replies[6].contains("waiting: 3"));
    assert_eq!(worker.new_calls.load(Ordering::Relaxed), 0);
    worker.gate.notify_one();
    wait_until(|| ch.any_text_containing("echo:/compact")).await;
    assert_eq!(worker.started_texts(), ["block", "queued", "/compact"]);
    assert_eq!(worker.new_calls.load(Ordering::Relaxed), 1);
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn queue_alias_rm_counts_only_owned_messages_and_never_reparses_text() {
    let k = ChannelKind::Qqbot;
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(k, 4000);
    let mut cfg = router_config();
    cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
    let (tx, stop, handle) = spawn_router(cfg, pool_with(&worker), vec![ch.clone()]);
    send_dm(&tx, k, "me", "0", "block").await;
    wait_until(|| worker.started_texts() == ["block"]).await;
    for msg in [
        dm(k, "other", "1", "secret"),
        dm(k, "me", "2", "left"),
        dm(k, "me", "3", "/reset"),
        dm(k, "me", "4", "right"),
        dm(k, "me", "5", "/q rm 2"),
        dm(k, "me", "6", "/queue rm 0"),
        dm(k, "me", "7", "/q rm 3"),
        dm(k, "me", "8", "/queue /reset"),
        dm(k, "me", "9", "/q /stop"),
        dm(k, "me", "10", "/q list"),
        inbound(k, ChatType::Group, "room", "me", "11", "/q ignored"),
        dm(k, "me", "12", "/status"),
    ] {
        tx.send(msg).await.unwrap();
    }
    wait_until(|| ch.any_text_containing("waiting:")).await;
    let own = ch.texts_for_chat("me");
    assert_eq!(own.len(), 5, "{own:?}");
    assert!(own[0].contains("已移除"));
    assert!(own[1..3].iter().all(|s| s.contains("编号")));
    assert!(own[3].contains("1. left\n2. right\n3. /reset\n4. /stop"));
    assert!(!own.join("").contains("secret"));
    assert!(own[4].contains("waiting: 5"));
    wait_until(|| !ch.texts_for_chat("room").is_empty()).await;
    assert!(ch.texts_for_chat("room")[0].contains("私聊"));
    worker.gate.notify_one();
    wait_until(|| ch.any_text_containing("echo:/stop")).await;
    assert_eq!(
        worker.started_texts(),
        ["block", "secret", "left", "right", "/reset", "/stop"]
    );
    assert_eq!(worker.new_calls.load(Ordering::Relaxed), 0);
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn queue_modes_and_invalid_subcommands_are_never_prompts() {
    let k = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(k, 2000);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    for (i, word) in [
        "steer",
        "steering",
        "followup",
        "follow-ups",
        "followups",
        "collect",
        "coalesce",
        "interrupt",
        "interrupts",
        "abort",
        "reset",
        "default",
        "STEER debounce:2s",
        "cap=3",
        "drop:old",
        "debounce:2s",
        "backlog",
        "edit 2 xyz",
        "move 1 2",
        "clear accidental",
        "rm +1",
        "rm one",
        "list 1",
    ]
    .iter()
    .enumerate()
    {
        send_dm(&tx, k, "me", &i.to_string(), &format!("/q {word}")).await;
        wait_until(|| ch.texts().len() > i).await;
        let reply = &ch.texts()[i];
        assert!(
            ["不支持", "用法", "编号"].iter().any(|s| reply.contains(s)),
            "{word}: {reply}"
        );
    }
    assert!(worker.started_texts().is_empty());
    finish_router(stop, handle).await;
}

#[tokio::test]
async fn verbose_is_per_real_chat_even_with_a_shared_session_and_resets_on_restart() {
    let k = ChannelKind::Weixin;
    let worker = FakeWorker::new(false);
    let ch = FakeChannel::new(k, 2000);
    let start = || {
        let mut cfg = router_config();
        cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
        cfg.agents[0].reply_mode = crate::config::ReplyMode::All;
        spawn_router(cfg, pool_with(&worker), vec![ch.clone()])
    };
    let (tx, stop, handle) = start();
    for (i, (who, text, expected)) in [
        ("me", "/verbose", "all"),
        ("me", "/v off", "final"),
        ("me", "/v unknown", "用法"),
        ("me", "/verbose", "final"),
        ("me", "steps:A|B", "B"),
        ("other", "steps:A|B", "A"),
        ("me", "/v on", "all"),
        ("me", "/verbose new", "all"),
        ("me", "/verbose all", "all"),
        ("me", "/v full", "all"),
        ("me", "steps:A|B", "A"),
        ("me", "/verbose off", "final"),
    ]
    .iter()
    .enumerate()
    {
        send_dm(&tx, k, who, &i.to_string(), text).await;
        wait_until(|| ch.texts().len() > i).await;
        let reply = &ch.texts()[i];
        assert!(reply.contains(expected), "{text}: {reply}");
        if i == 4 {
            assert_eq!(reply, "B");
        }
    }
    assert_eq!(worker.started_texts(), ["steps:A|B"; 3]);
    finish_router(stop, handle).await;
    let (tx, stop, handle) = start();
    send_dm(&tx, k, "me", "again", "/v").await;
    wait_until(|| ch.texts().len() > 12).await;
    assert!(ch.texts().last().unwrap().contains("all"));
    finish_router(stop, handle).await;
}

#[tokio::test(start_paused = true)]
async fn attachment_wait_burst_renews_deadline_and_immediately_uses_caption() {
    let k = ChannelKind::Weixin;
    let ch = FakeChannel::new(k, 2000);
    let worker = FakeWorker::new(false);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    for i in 0..4 {
        if i > 0 {
            tokio::time::advance(Duration::from_secs(2)).await;
        }
        tx.send(pending_file(k, "me", &format!("f{i}")))
            .await
            .unwrap();
        send_dm(&tx, k, "other", &format!("m{i}"), "/whoami").await;
        advance_until(0, || ch.texts_for_chat("other").len() > i).await;
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    send_dm(&tx, k, "me", "text", "caption").await;
    advance_until(0, || ch.any_text_containing("caption")).await;
    assert_eq!(
        worker.started_texts(),
        [format!(
            "{}caption",
            "[Attachment could not be saved]\n".repeat(4)
        )]
    );
    finish_router(stop, handle).await;
}

#[tokio::test(start_paused = true)]
async fn attachment_wait_stop_only_cancels_own_idle_batch_and_clear_is_independent() {
    let k = ChannelKind::Qqbot;
    let ch = FakeChannel::new(k, 4000);
    let worker = FakeWorker::new(false);
    let (tx, stop, handle) = spawn_default(&worker, &ch);
    send_dm(&tx, k, "me", "0", "block").await;
    advance_until(0, || worker.started_texts() == ["block"]).await;
    tx.send(pending_file(k, "me", "1")).await.unwrap();
    tx.send(pending_file(k, "me", "2")).await.unwrap();
    send_dm(&tx, k, "me", "3", "/stop").await;
    advance_until(0, || ch.any_text_containing("cancelled current turn")).await;
    tx.send(inbound(k, ChatType::Dm, "me", "other", "4", "/stop"))
        .await
        .unwrap();
    advance_until(0, || ch.any_text_containing("nothing to cancel")).await;
    send_dm(&tx, k, "me", "5", "/queue").await;
    advance_until(0, || ch.any_text_containing("排队 2 条")).await;
    tokio::time::advance(Duration::from_millis(4999)).await;
    send_dm(&tx, k, "me", "6", "/stop").await;
    advance_until(0, || ch.texts_for_chat("me").len() >= 4).await;
    assert!(ch.any_text_containing("已取消 2 条"), "{:?}", ch.texts());
    tokio::time::advance(Duration::from_secs(10)).await;
    tx.send(pending_file(k, "me", "7")).await.unwrap();
    send_dm(&tx, k, "me", "8", "/q clear").await;
    advance_until(0, || ch.any_text_containing("已清理 1 条")).await;
    send_dm(&tx, k, "me", "9", "next").await;
    advance_until(0, || ch.any_text_containing("echo:next")).await;
    assert_eq!(worker.started_texts(), ["block", "next"]);
    finish_router(stop, handle).await;
}
