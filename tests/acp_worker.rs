//! Integration tests for the resident ACP worker pool (Milestone M2).
//!
//! These drive real child processes: `tests/fixtures/mock_acp.rs` is a
//! std-only mock ACP agent compiled with `rustc --edition=2024` into a
//! temp directory and spawned over stdio NDJSON by the worker pool. The
//! mock logs every line it receives (plus a `READY pid=.. cwd=..` line)
//! to a per-test file the assertions poll.

use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use acpclaw::acp::{ResidentWorker, TurnResult, WorkerPhase, WorkerPool};
use acpclaw::channels::Channel;
use acpclaw::config::{
    AgentConfig, Channels, Config, PermissionMode, ScheduleConfig, SessionScope,
};
use acpclaw::router;
use acpclaw::state::{self, SessionRecord, StateStore};
use acpclaw::types::ReplyContext;
use acpclaw::types::{ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, TurnKey};
use agent_client_protocol::schema::v1::SessionId;
use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const AGENT: &str = "test-agent";

fn mock_binary() -> PathBuf {
    static MOCK: OnceLock<(tempfile::TempDir, PathBuf)> = OnceLock::new();
    let (_, path) = MOCK.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("mock_acp");
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_acp.rs");
        let status = Command::new("rustc")
            .arg("--edition=2024")
            .arg("-o")
            .arg(&out)
            .arg(&src)
            .status()
            .unwrap();
        assert!(status.success(), "rustc failed for mock_acp.rs");
        (dir, out)
    });
    path.clone()
}

struct Scenario {
    #[allow(dead_code)]
    dir: tempfile::TempDir,
    home: PathBuf,
    log: PathBuf,
    state_dir: PathBuf,
    agent: AgentConfig,
}

fn scenario_with(
    extra_env: &[(&str, &str)],
    model: Option<&str>,
    mode: PermissionMode,
) -> Scenario {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let log = dir.path().join("mock.log");
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("MOCK_ACP_LOG".to_string(), log.display().to_string());
    env.insert("MOCK_MARKER".to_string(), "marker-123".to_string());
    for (key, value) in extra_env {
        env.insert(key.to_string(), value.to_string());
    }
    let agent = AgentConfig {
        tools: false,
        reply_mode: Default::default(),
        save_memory_on_new: false,
        inbox_retention_days: 0,
        session_scope: Default::default(),
        name: AGENT.to_string(),
        home_dir: home.clone(),
        command: vec![mock_binary().display().to_string()],
        env,
        model: model.map(str::to_string),
        permission_mode: mode,
        routes: Vec::new(),
    };
    Scenario {
        state_dir: dir.path().join("state"),
        dir,
        home,
        log,
        agent,
    }
}

fn chat_key(chat_id: &str) -> ChatKey {
    ChatKey {
        channel: ChannelKind::Qqbot,
        chat_type: ChatType::Dm,
        chat_id: chat_id.to_string(),
    }
}

fn turn_key(chat_id: &str) -> TurnKey {
    TurnKey {
        agent: AGENT.to_string(),
        chat: chat_key(chat_id),
    }
}

async fn start_pool(scenario: &Scenario) -> (Arc<dyn WorkerPool>, Arc<dyn StateStore>) {
    start_pool_preseeded(scenario, None).await
}

async fn save_session(store: &Arc<dyn StateStore>, chat: &str, session: &str, model: Option<&str>) {
    store
        .save_session(SessionRecord {
            initial_model: None,
            preview: None,
            previous: vec![],
            empty: false,
            model: model.map(str::to_owned),
            key: turn_key(chat),
            session_id: SessionId::new(session),
        })
        .await
        .unwrap();
}

async fn start_pool_preseeded(
    scenario: &Scenario,
    preseed: Option<(&str, &str)>,
) -> (Arc<dyn WorkerPool>, Arc<dyn StateStore>) {
    let store = state::open(&scenario.state_dir).await.unwrap();
    if let Some((chat_id, session_id)) = preseed {
        save_session(&store, chat_id, session_id, None).await;
    }
    let pool = acpclaw::acp::start(std::slice::from_ref(&scenario.agent), Arc::clone(&store))
        .await
        .unwrap();
    (pool, store)
}

fn worker_of(pool: &Arc<dyn WorkerPool>) -> Arc<dyn ResidentWorker> {
    pool.worker(AGENT).expect("test agent worker")
}

fn read_log(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn transcripts(home: &Path) -> String {
    fs::read_dir(home.join("conversations"))
        .unwrap()
        .map(|entry| fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect()
}

fn count_occurrences(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

async fn wait_log_contains(path: &Path, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = read_log(path);
        if log.contains(needle) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {needle:?} in mock log:\n{log}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_log_count(path: &Path, needle: &str, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = read_log(path);
        if count_occurrences(&log, needle) >= expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {expected} x {needle:?} in mock log:\n{log}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn pid_alive(pid: u32) -> bool {
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

async fn wait_pid_dead(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_alive(pid) {
        assert!(Instant::now() < deadline, "pid {pid} still alive after 5s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn status_text(worker: &Arc<dyn ResidentWorker>, chat: &ChatKey) -> String {
    let status = worker.status(chat);
    format!(
        "phase={:?} pid={:?} uptime={:?} session={:?} prompting={}",
        status.phase,
        status.pid,
        status.uptime,
        status.session_id.as_ref().map(|id| id.to_string()),
        status.prompting
    )
}

async fn wait_ready_pid(worker: &Arc<dyn ResidentWorker>, chat: &ChatKey) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = worker.status(chat);
        if status.phase == WorkerPhase::Ready
            && let Some(pid) = status.pid
        {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for ready worker: {}",
            status_text(worker, chat)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_pid_changes(worker: &Arc<dyn ResidentWorker>, chat: &ChatKey, old_pid: u32) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let status = worker.status(chat);
        if status.phase == WorkerPhase::Ready && status.pid.is_some_and(|pid| pid != old_pid) {
            return status.pid.unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for pid change from {old_pid}: {}",
            status_text(worker, chat)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn prompt(
    worker: &Arc<dyn ResidentWorker>,
    chat: &ChatKey,
    text: &str,
) -> Result<TurnResult> {
    tokio::time::timeout(
        Duration::from_secs(10),
        worker.prompt(chat.clone(), text.to_string()),
    )
    .await
    .expect("prompt timed out")
}

fn completed(result: TurnResult) -> String {
    match result {
        TurnResult::Completed(reply) => reply.text,
        TurnResult::Partial(text) => panic!("expected Completed, got partial text: {text}"),
        TurnResult::Cancelled => panic!("expected Completed, got Cancelled"),
    }
}

fn session_of(worker: &Arc<dyn ResidentWorker>, chat: &ChatKey) -> String {
    worker
        .status(chat)
        .session_id
        .map(|id| id.to_string())
        .expect("live session id in status")
}

// ---------- capturing channel + router harness ----------

struct CapturingChannel {
    fail_next: AtomicBool,
    confirmation: Mutex<Option<(CancellationToken, CancellationToken)>>,
    kind: ChannelKind,
    sent: Mutex<Vec<OutboundMessage>>,
}

impl CapturingChannel {
    fn new() -> Arc<Self> {
        Self::with_kind(ChannelKind::Qqbot)
    }

    fn with_kind(kind: ChannelKind) -> Arc<Self> {
        Arc::new(Self {
            kind,
            fail_next: AtomicBool::new(false),
            sent: Mutex::new(Vec::new()),
            confirmation: Mutex::default(),
        })
    }

    fn texts(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|message| message.text.clone())
            .collect()
    }

    fn joined(&self) -> String {
        self.texts().join("\n")
    }
}

impl Channel for CapturingChannel {
    fn kind(&self) -> ChannelKind {
        self.kind
    }

    fn max_chars(&self) -> NonZeroUsize {
        NonZeroUsize::new(4000).unwrap()
    }

    fn run(
        &self,
        _inbound: mpsc::Sender<InboundMessage>,
        _shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { Ok(()) })
    }

    fn send_media(
        &self,
        chat: ChatKey,
        reply_context: ReplyContext,
        path: acpclaw::media::MediaPath,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.sent.lock().unwrap().push(OutboundMessage {
                chat,
                reply_context,
                text: format!("file:{path:?}"),
            });
            Ok(())
        })
    }

    fn send_chunk(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.fail_next.swap(false, Ordering::SeqCst) {
                anyhow::bail!("mock channel unavailable");
            }
            let hook = self.confirmation.lock().unwrap().clone();
            if message.text.contains("/cancel 1")
                && let Some((started, resume)) = hook
            {
                started.cancel();
                resume.cancelled().await;
            }
            self.sent.lock().unwrap().push(message);
            Ok(())
        })
    }
}

fn inbound(msg_id: &str, text: &str) -> InboundMessage {
    InboundMessage {
        quote: None,
        attachments: vec![],
        chat: chat_key("peer-1"),
        peer_id: "peer-1".to_string(),
        msg_id: msg_id.to_string(),
        text: text.to_string(),
        reply_context: None,
    }
}

async fn wait_captured(channel: &CapturingChannel, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if channel.joined().contains(needle) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for captured {needle:?}; captured: {:?}",
            channel.texts()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// Wait for the reply to this exact query. A previous /jobs response
// or unrelated proactive delivery cannot satisfy the barrier.
async fn query_until(
    tx: &mpsc::Sender<InboundMessage>,
    channel: &CapturingChannel,
    command: &str,
    expected: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut poll = tokio::time::interval(Duration::from_millis(15));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        poll.tick().await;
        let id = uuid::Uuid::new_v4().to_string();
        tx.send(inbound(&id, command)).await.unwrap();
        loop {
            assert!(
                Instant::now() < deadline,
                "{command} did not report {expected}: {:?}",
                channel.texts().last()
            );
            let result = channel.sent.lock().unwrap().iter().rev().find_map(|m| {
                matches!(&m.reply_context,ReplyContext::Qqbot{msg_id,..} if msg_id==&id)
                    .then(|| m.text.contains(expected))
            });
            match result {
                Some(true) => return,
                Some(false) => break,
                None => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
    }
}

type RouterHandle = (
    mpsc::Sender<InboundMessage>,
    CancellationToken,
    tokio::task::JoinHandle<Result<()>>,
);

fn spawn_router(
    scenario: &Scenario,
    pool: Arc<dyn WorkerPool>,
    channel: Arc<CapturingChannel>,
) -> RouterHandle {
    router_with(scenario, pool, vec![channel], vec![])
}

fn router_with(
    scenario: &Scenario,
    pool: Arc<dyn WorkerPool>,
    channels: Vec<Arc<dyn Channel>>,
    schedules: Vec<ScheduleConfig>,
) -> RouterHandle {
    router_allowed(scenario, pool, channels, schedules, None)
}

fn router_allowed(
    scenario: &Scenario,
    pool: Arc<dyn WorkerPool>,
    channels: Vec<Arc<dyn Channel>>,
    schedules: Vec<ScheduleConfig>,
    owners: Option<Vec<String>>,
) -> RouterHandle {
    let mut settings = Channels::default();
    settings.qqbot.allow_from = owners;
    let config = Config {
        attachment_wait_secs: 5,
        timezone: None,
        schedules,
        log_level: "info".to_string(),
        state_dir: scenario.state_dir.clone(),
        default_agent: Some(AGENT.to_string()),
        agents: vec![scenario.agent.clone()],
        channels: settings,
    };
    start_router(config, pool, channels)
}

fn start_router(
    config: Config,
    pool: Arc<dyn WorkerPool>,
    channels: Vec<Arc<dyn Channel>>,
) -> RouterHandle {
    let router = router::build(Arc::new(config), pool, channels).unwrap();
    let (tx, rx) = mpsc::channel(128);
    let token = CancellationToken::new();
    let handle = tokio::spawn(router.run(rx, token.clone()));
    (tx, token, handle)
}

async fn finish_router(token: CancellationToken, handle: tokio::task::JoinHandle<Result<()>>) {
    token.cancel();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("router should stop promptly")
        .unwrap()
        .unwrap();
}

#[path = "acp_worker/mcp.rs"]
mod mcp;
#[path = "acp_worker/resume.rs"]
mod resume;

// ---------- tests ----------

#[tokio::test]
async fn channel_secrets_are_scrubbed_before_agent_env() {
    // Give the pool a real parent environment without mutating parallel tests.
    if std::env::var_os("MOCK_PARENT_TOKEN").is_none() {
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "channel_secrets_are_scrubbed_before_agent_env"])
            .env("MOCK_PARENT_TOKEN", "private")
            .env("QQ_CLIENT_SECRET", "private")
            .env("QQ_APP_ID", "parent")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }

    let scenario = scenario_with(&[("QQ_APP_ID", "explicit")], None, PermissionMode::DenyAll);
    let mut channels = Channels::default();
    channels.weixin.token_env = Some("MOCK_PARENT_TOKEN".into());
    let pool = acpclaw::acp::start_with_channels(
        &[scenario.agent],
        &channels,
        state::open(&scenario.state_dir).await.unwrap(),
    )
    .await
    .unwrap();
    wait_ready_pid(&worker_of(&pool), &chat_key("chat-1")).await;
    pool.shutdown().await.unwrap();
    assert!(read_log(&scenario.log).contains("secrets_absent=true explicit_id=true"));
}

#[tokio::test]
async fn shared_fifo_keeps_origins_and_controls_one_session() {
    let mut scenario = scenario_with(
        &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
        None,
        PermissionMode::DenyAll,
    );
    scenario.agent.session_scope = SessionScope::Shared;
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let wx = CapturingChannel::with_kind(ChannelKind::Weixin);
    let (tx, token, handle) = router_with(
        &scenario,
        pool.clone(),
        vec![wx.clone(), qq.clone()],
        vec![],
    );
    let weixin = |id, text| {
        let mut msg = inbound(id, text);
        msg.chat.channel = ChannelKind::Weixin;
        msg.chat.chat_id = "wx-user".into();
        msg.peer_id = "wx-user".into();
        msg.reply_context = Some(ReplyContext::Weixin {
            run_id: None,
            context_token: Some("wx-token".into()),
        });
        msg
    };
    tx.send(weixin("1", "hello")).await.unwrap();
    wait_captured(&wx, "echo:hello").await;
    tx.send(weixin("2", "block")).await.unwrap();
    wait_log_contains(&scenario.log, "\"block\"").await;
    let old = session_of(&worker_of(&pool), &chat_key("peer-1"));
    tx.send(inbound("1", "queued")).await.unwrap();
    tx.send(inbound("2", "/status")).await.unwrap();
    wait_captured(&qq, "waiting: 1").await;
    assert!(qq.joined().contains(&old));
    assert!(!qq.joined().contains("echo:queued"));
    tx.send(inbound("3", "/stop")).await.unwrap();
    wait_captured(&qq, "cancelled current turn").await;
    wait_captured(&qq, "echo:queued").await;
    let log = transcripts(&scenario.home);
    assert!(
        log.contains("UTC | weixin | ") && log.contains("\nuser: hello\nassistant: echo:hello")
    );
    assert!(
        log.contains("UTC | qqbot | ") && log.contains("\nuser: queued\nassistant: echo:queued")
    );
    assert!(log.contains(r#""chat_id":"wx-user""#) && log.contains(r#""peer_id":"wx-user""#));
    assert!(log.contains(r#""chat_id":"peer-1""#) && log.contains(r#""peer_id":"peer-1""#));
    assert!(!log.contains("<memory_context>"));
    assert!(!log.contains("user: block"));
    assert_eq!(
        read_log(&scenario.log).matches("\"session/new\"").count(),
        1
    );
    tx.send(weixin("4", "/model mock-model-1")).await.unwrap();
    tx.send(inbound("5", "/model")).await.unwrap();
    wait_captured(&qq, "current model: mock-model-1").await;
    tx.send(weixin("6", "/new")).await.unwrap();
    wait_captured(&wx, "new session started").await;
    assert_ne!(session_of(&worker_of(&pool), &chat_key("peer-1")), old);
    assert!(wx.sent.lock().unwrap().iter().all(|msg| msg.chat.chat_id=="wx-user" && matches!(&msg.reply_context,ReplyContext::Weixin{context_token:Some(t),..} if t=="wx-token")));
    assert!(qq.sent.lock().unwrap().iter().any(|msg| msg.chat.chat_id=="peer-1" && msg.text=="echo:queued" && matches!(&msg.reply_context,ReplyContext::Qqbot{msg_id,msg_seq:1} if msg_id=="1")));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_query_switch_rejection_and_durable_per_chat_override() {
    let scenario = scenario_with(
        &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
        Some("default-model"),
        PermissionMode::DenyAll,
    );
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let (tx, token, handle) = spawn_router(&scenario, pool.clone(), qq.clone());
    for (id, text) in [
        ("1", "/model"),
        ("2", "/model mock-model-1"),
        ("3", "/model unknown"),
        ("4", "/model"),
    ] {
        tx.send(inbound(id, text)).await.unwrap();
    }
    wait_captured(&qq, "current model: mock-model-1").await;
    let replies = qq.texts();
    assert!(replies[0].contains("current model: default-model"));
    assert!(replies[0].contains("available: default-model, mock-model-1"));
    assert!(replies[1].contains("model set to mock-model-1"));
    assert!(replies[2].contains("unknown") && replies[2].starts_with("error:"));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    assert_eq!(
        worker
            .model(chat_key("peer-1"), None)
            .await
            .unwrap()
            .current,
        "mock-model-1"
    );
    assert_eq!(
        worker.model(chat_key("other"), None).await.unwrap().current,
        "default-model"
    );
    let log = read_log(&scenario.log);
    assert!(log.contains("\"session/load\""));
    assert_eq!(
        log.matches("\"session/set_config_option\"").count(),
        2,
        "{log}"
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn retired_model_falls_back_once_and_can_be_replaced_in_chat() {
    for (configured, first, expected) in [
        (Some("mock-model-1"), "hello", "echo:hello"),
        (None, "/model", "current model: default-model"),
        (None, "/new", "new session started:"),
        (None, "/model mock-model-1", "model set to mock-model-1"),
    ] {
        let scenario = scenario_with(
            &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
            configured,
            PermissionMode::DenyAll,
        );
        let (pool, store) = start_pool(&scenario).await;
        let key = turn_key("peer-1");
        save_session(&store, "peer-1", "old", Some("retired-model")).await;
        let channel = CapturingChannel::new();
        let (tx, token, handle) = spawn_router(&scenario, pool.clone(), channel.clone());
        tx.send(inbound("1", first)).await.unwrap();
        wait_captured(&channel, "retired-model").await;
        let reply = channel.joined();
        assert!(
            reply.contains("unavailable") && reply.contains(expected),
            "{reply}"
        );
        assert!(
            reply.contains(configured.unwrap_or("default-model")),
            "{reply}"
        );
        let record = store.session_record(&key).unwrap().unwrap();
        assert_eq!(record.session_id.to_string() == "old", first != "/new");
        let switched = first == "/model mock-model-1";
        assert_eq!(record.model.as_deref(), switched.then_some("mock-model-1"));
        if !switched {
            tx.send(inbound("2", "/model mock-model-1")).await.unwrap();
            wait_captured(&channel, "model set to mock-model-1").await;
        }
        tx.send(inbound("3", "/model")).await.unwrap();
        wait_captured(&channel, "current model: mock-model-1").await;
        assert_eq!(channel.joined().matches("retired-model").count(), 1);
        let log = read_log(&scenario.log);
        assert_eq!(
            log.matches("\"session/set_config_option\"").count(),
            1,
            "{log}"
        );
        assert!(!log.contains("retired-model"));
        finish_router(token, handle).await;
        pool.shutdown().await.unwrap();
        let reopened = state::open(&scenario.state_dir).await.unwrap();
        assert_eq!(
            reopened
                .session_record(&key)
                .unwrap()
                .unwrap()
                .model
                .as_deref(),
            Some("mock-model-1")
        );
    }
}

#[tokio::test]
async fn retired_model_without_a_selector_uses_agent_default_and_repairs_state() {
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, store) = start_pool(&scenario).await;
    let key = turn_key("peer-1");
    save_session(&store, "peer-1", "old", Some("retired-model")).await;
    let worker = worker_of(&pool);
    let reply = completed(prompt(&worker, &key.chat, "hello").await.unwrap());
    assert_eq!(reply, "echo:hello");
    let notice = worker.take_notice(&key.chat).unwrap();
    assert!(notice.contains("retired-model") && notice.contains("agent default"));
    assert!(worker.model(key.chat.clone(), None).await.is_err());
    pool.shutdown().await.unwrap();
    let reopened = state::open(&scenario.state_dir).await.unwrap();
    let record = reopened.session_record(&key).unwrap().unwrap();
    assert_eq!(record.session_id.to_string(), "old");
    assert_eq!(record.model, None);
}

#[tokio::test]
async fn unsupported_model_is_a_chat_error_and_does_not_block_prompts() {
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let (tx, token, handle) = spawn_router(&scenario, pool.clone(), qq.clone());
    tx.send(inbound("1", "/model")).await.unwrap();
    tx.send(inbound("2", "/model missing")).await.unwrap();
    tx.send(inbound("3", "normal")).await.unwrap();
    wait_captured(&qq, "echo:normal").await;
    assert_eq!(
        qq.joined().matches("model selection unsupported").count(),
        2
    );
    assert!(!read_log(&scenario.log).contains("session/set_config_option"));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn gated_schedules_share_interactive_fifo_and_report_delivery() {
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    fs::write(scenario.home.join("ready"), "").unwrap();
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let job = |name: &str| ScheduleConfig {
        timeout_secs: 3600,
        permission_mode: None,
        timezone: None,
        catch_up_secs: None,
        name: name.into(),
        agent: AGENT.into(),
        every_secs: Some(1),
        cron: None,
        prompt: format!("job-{name}"),
        deliver: chat_key("peer-1"),
        gate_command: vec!["test".into(), "-f".into(), name.into()],
    };
    let pending = ScheduleConfig {
        gate_command: vec![
            "sh".into(),
            "-c".into(),
            "echo started > gate.log; exec sleep 60".into(),
        ],
        ..job("pending")
    };
    let (tx, token, handle) = router_with(
        &scenario,
        pool.clone(),
        vec![qq.clone()],
        vec![job("ready"), job("missing"), pending],
    );
    tx.send(inbound("1", "block")).await.unwrap();
    wait_log_contains(&scenario.log, "</memory_context>\\n\\nblock\"").await;
    query_until(&tx, &qq, "/jobs", "missing (test-agent): gated").await;
    query_until(&tx, &qq, "/status", "waiting: 1").await;
    assert!(!read_log(&scenario.log).contains("job-ready"));
    tx.send(inbound("2", "/stop")).await.unwrap();
    wait_captured(&qq, "echo:job-ready").await;
    assert!(transcripts(&scenario.home).contains("user: job-ready\nassistant: echo:job-ready"));
    query_until(&tx, &qq, "/jobs", "ready (test-agent): ok (").await;
    assert!(qq.joined().contains(" UTC)"));
    assert!(!read_log(&scenario.log).contains("job-missing"));
    wait_log_contains(&scenario.home.join("gate.log"), "started").await;
    assert!(!read_log(&scenario.log).contains("job-pending"));
    assert!(
        qq.sent
            .lock()
            .unwrap()
            .iter()
            .any(|msg| msg.text == "echo:job-ready"
                && msg.chat == chat_key("peer-1")
                && matches!(msg.reply_context, ReplyContext::Proactive))
    );
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_before_first_message_with_cwd_env_and_initialize() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");

    // Startup before any message: a live pid, ready phase, correct
    // cwd/env in the mock's READY line, and an initialize handshake.
    let pid = wait_ready_pid(&worker, &chat).await;
    wait_log_contains(&scenario.log, &format!("READY pid={pid}")).await;
    let canonical_home = fs::canonicalize(&scenario.home).unwrap();
    wait_log_contains(&scenario.log, &format!("cwd={}", canonical_home.display())).await;
    wait_log_contains(&scenario.log, "marker=marker-123").await;
    wait_log_contains(&scenario.log, "\"initialize\"").await;

    let text = completed(prompt(&worker, &chat, "hello-world").await.unwrap());
    assert_eq!(text, "echo:hello-world");
    let first = read_log(&scenario.log);
    assert!(first.contains("<memory_context>"));
    assert!(first.contains("# Core Memory"));
    assert!(first.contains("# Memory rules"));
    assert!(first.contains("</memory_context>\\n\\nhello-world"));

    let status = worker.status(&chat);
    assert_eq!(status.phase, WorkerPhase::Ready);
    assert_eq!(status.pid, Some(pid));
    assert!(status.uptime.is_some());
    assert!(!status.prompting);
    let session_id = session_of(&worker, &chat);
    assert_eq!(
        store
            .session(&turn_key("chat-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        session_id
    );

    // Second prompt reuses the same resident pid and session; the
    // handshake happened exactly once.
    let text = completed(prompt(&worker, &chat, "again").await.unwrap());
    assert_eq!(text, "echo:again");
    assert_eq!(worker.status(&chat).pid, Some(pid));
    assert_eq!(session_of(&worker, &chat), session_id);
    let log = read_log(&scenario.log);
    assert_eq!(count_occurrences(&log, "\"initialize\""), 1, "{log}");
    assert_eq!(log.matches("<memory_context>").count(), 1);

    pool.shutdown().await.unwrap();
    wait_pid_dead(pid).await;
}

#[tokio::test]
async fn session_write_outage_keeps_live_chat_and_retries_the_latest_session() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, store) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let path = s.state_dir.join("sessions.json");
    fs::create_dir(&path).unwrap();
    let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
    tx.send(inbound("1", "during")).await.unwrap();
    support::bounded(async {
        while channel.texts().is_empty() {
            tokio::task::yield_now().await
        }
    })
    .await;
    assert!(
        channel.joined().contains("echo:during") && channel.joined().contains("sessions.json"),
        "{:?}",
        channel.texts()
    );
    tx.send(inbound("2", "/new")).await.unwrap();
    wait_captured(&channel, "new session started").await;
    let id = session_of(&worker_of(&pool), &chat_key("peer-1"));
    assert!(!channel.texts().last().unwrap().contains("sessions.json"));
    tx.send(inbound("3", "/status")).await.unwrap();
    wait_captured(&channel, "waiting:").await;
    assert!(channel.texts().last().unwrap().contains("sessions.json"));
    fs::remove_dir(&path).unwrap();
    tx.send(inbound("4", "after")).await.unwrap();
    wait_captured(&channel, "echo:after").await;
    assert!(!channel.texts().last().unwrap().contains("sessions.json"));
    let key = TurnKey {
        agent: AGENT.into(),
        chat: chat_key("peer-1"),
    };
    let record = store.session_record(&key).unwrap().unwrap();
    assert_eq!(record.session_id.to_string(), id);
    assert!(!record.empty);
    assert_eq!(read_log(&s.log).matches("\"session/new\"").count(), 2);
    fs::rename(&path, s.state_dir.join("saved.json")).unwrap();
    fs::create_dir(&path).unwrap();
    tx.send(inbound("5", "/new")).await.unwrap();
    support::bounded(async {
        while channel.texts().len() < 5 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(channel.texts().last().unwrap().contains("sessions.json"));
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn unavailable_history_and_memory_are_visible_without_stopping_chat() {
    for (name, warning) in [("conversations", "对话记录"), ("memory", "记忆")] {
        for bytes in [b"".as_slice(), b"damaged"] {
            let s = scenario_with(&[], None, PermissionMode::AutoApprove);
            let path = s.home.join(name);
            fs::write(&path, bytes).unwrap();
            let (pool, _) = start_pool(&s).await;
            let channel = CapturingChannel::new();
            let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
            tx.send(inbound("1", "test")).await.unwrap();
            wait_captured(&channel, "echo:test").await;
            assert!(channel.joined().contains(warning), "{:?}", channel.texts());
            tx.send(inbound("again", "again")).await.unwrap();
            wait_captured(&channel, "echo:again").await;
            assert!(!channel.texts().last().unwrap().contains(warning));
            tx.send(inbound("2", "/status")).await.unwrap();
            wait_captured(&channel, "waiting:").await;
            assert!(channel.texts().last().unwrap().contains(warning));
            assert_eq!(fs::read(&path).unwrap(), bytes);
            fs::remove_file(&path).unwrap();
            acpclaw::memory::ensure_memory_scaffold(&s.home).unwrap();
            tx.send(inbound("3", "/new")).await.unwrap();
            tx.send(inbound("4", "recovered")).await.unwrap();
            wait_captured(&channel, "echo:recovered").await;
            assert!(!channel.texts().last().unwrap().contains(warning));
            fs::rename(&path, s.home.join("saved")).unwrap();
            fs::write(&path, bytes).unwrap();
            tx.send(inbound("5", "/new")).await.unwrap();
            tx.send(inbound("6", "broken-again")).await.unwrap();
            wait_captured(&channel, "echo:broken-again").await;
            assert!(channel.texts().last().unwrap().contains(warning));
            finish_router(stop, handle).await;
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn attachment_failure_is_visible_on_the_agent_error_not_the_next_reply() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), channel.clone());
    let mut msg = inbound("1", "crash");
    for name in ["first.png", "next.png"] {
        msg.attachments.push(acpclaw::types::InboundAttachment {
            filename: name.into(),
            content_type: None,
            aes_key: None,
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            url: "data:,mock".parse().unwrap(),
        });
    }
    tx.send(msg).await.unwrap();
    wait_captured(&channel, "error:").await;
    tx.send(inbound("2", "after")).await.unwrap();
    wait_captured(&channel, "echo:after").await;
    let texts = channel.texts();
    assert_eq!(
        read_log(&s.log)
            .matches("Attachment could not be saved")
            .count(),
        2
    );
    assert!(
        texts[0].contains("2 个附件未保存") && texts[0].contains("error:"),
        "{texts:?}"
    );
    assert!(!texts[1].contains("附件未保存"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn damaged_or_empty_inbox_reports_attachment_failure_and_still_answers() {
    for bytes in [b"".as_slice(), b"damaged"] {
        let s = scenario_with(&[], None, PermissionMode::AutoApprove);
        let path = s.home.join(".inbox");
        fs::write(&path, bytes).unwrap();
        let (pool, _) = start_pool(&s).await;
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
        let http = support::Http::bind().await;
        let mut msg = inbound("1", "hi");
        msg.attachments.push(acpclaw::types::InboundAttachment {
            filename: "photo.png".into(),
            content_type: None,
            aes_key: None,
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            url: format!("{}/item", http.url).parse().unwrap(),
        });
        tx.send(msg).await.unwrap();
        support::bounded(async {
            http.expect("GET /item")
                .await
                .raw(200, "Content-Type: image/png", b"data")
                .await;
            wait_captured(&channel, "echo:hi").await;
        })
        .await;
        assert!(
            channel.joined().contains("附件未保存"),
            "{:?}",
            channel.texts()
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn unavailable_transcript_does_not_fail_replies() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(scenario.home.join("conversations"), "occupied").unwrap();
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let result = prompt(&worker, &chat_key("chat-1"), "hello").await.unwrap();
    assert_eq!(completed(result), "echo:hello");
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn split_utf8_output_is_assembled_losslessly() {
    let scenario = scenario_with(
        &[("MOCK_ACP_SPLIT_UTF8", "1")],
        None,
        PermissionMode::AutoApprove,
    );
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-utf8");
    wait_ready_pid(&worker, &chat).await;

    let text = completed(prompt(&worker, &chat, "héllo🌍world").await.unwrap());
    assert_eq!(text, "echo:héllo🌍world");

    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn router_status_and_new_report_live_child_and_persist_new_session() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("peer-1");
    let pid = wait_ready_pid(&worker, &chat).await;

    let channel = CapturingChannel::new();
    let (tx, token, handle) = spawn_router(&scenario, Arc::clone(&pool), Arc::clone(&channel));

    tx.send(inbound("m1", "hello")).await.unwrap();
    wait_captured(&channel, "echo:hello").await;
    let first_session = session_of(&worker, &chat);
    assert_eq!(
        store
            .session(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        first_session
    );

    tx.send(inbound("m2", "/status")).await.unwrap();
    wait_captured(&channel, "phase: ready").await;
    let joined = channel.joined();
    assert!(joined.contains(&format!("pid: {pid}")), "{joined}");
    assert!(
        joined.contains(&format!("session: {first_session}")),
        "{joined}"
    );
    assert!(
        joined.contains("prompting: false") || joined.contains("active: false"),
        "{joined}"
    );

    tx.send(inbound("m3", "/new")).await.unwrap();
    wait_captured(&channel, "new session started:").await;
    let new_text = channel
        .texts()
        .into_iter()
        .find(|text| text.contains("new session started:"))
        .unwrap();
    let new_session = new_text
        .trim()
        .strip_prefix("new session started:")
        .unwrap()
        .trim()
        .to_string();
    assert_ne!(new_session, first_session);
    // The new id is persisted and published before the acknowledgement.
    assert_eq!(
        store
            .session(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        new_session
    );
    assert_eq!(session_of(&worker, &chat), new_session);

    tx.send(inbound("m4", "again")).await.unwrap();
    wait_captured(&channel, "echo:again").await;
    let log = read_log(&scenario.log);
    assert_eq!(count_occurrences(&log, "\"session/new\""), 2, "{log}");
    assert_eq!(log.matches("<memory_context>").count(), 2);
    assert!(log.contains("</memory_context>\\n\\nagain"));

    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
    wait_pid_dead(pid).await;
}

#[tokio::test]
async fn stop_survives_a_failed_generation_and_still_works_in_backoff() {
    let scenario = scenario_with(
        &[("MOCK_ACP_STALL_ONCE", "initialize")],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("first");
    wait_log_contains(&scenario.log, "STALLED initialize").await;
    let pid = worker.status(&chat).pid.unwrap();

    // Poll by hand so the supervisor can clear the failed generation
    // before either prompt gets another chance to observe cancellation.
    let mut first = worker.prompt(chat.clone(), "never-send-first".into());
    let mut second = worker.prompt(chat_key("second"), "never-send-second".into());
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert!(worker.cancel(chat.clone()).await.unwrap());
    use rustix::process::{Pid, Signal, kill_process};
    kill_process(Pid::from_raw(pid.cast_signed()).unwrap(), Signal::KILL).unwrap();
    wait_for_backoff(&worker, &chat).await;
    assert!(worker.status(&chat_key("second")).prompting);
    assert!(worker.cancel(chat_key("second")).await.unwrap());
    let mut third = worker.prompt(chat_key("third"), "never-send-third".into());
    assert!(futures::poll!(&mut third).is_pending());
    assert!(worker.cancel(chat_key("third")).await.unwrap());
    expect_cancelled(second).await;
    expect_cancelled(third).await;

    wait_pid_changes(&worker, &chat, pid).await;
    expect_cancelled(first).await;
    assert!(!worker.status(&chat).prompting);
    assert_eq!(
        completed(prompt(&worker, &chat, "later").await.unwrap()),
        "echo:later"
    );
    assert!(!read_log(&scenario.log).contains("never-send"));
    pool.shutdown().await.unwrap();
}

async fn wait_for_backoff(worker: &Arc<dyn ResidentWorker>, chat: &ChatKey) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while worker.status(chat).phase != WorkerPhase::Backoff {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker never entered backoff");
}

async fn expect_cancelled(turn: impl Future<Output = Result<TurnResult>>) {
    let result = tokio::time::timeout(Duration::from_secs(1), turn)
        .await
        .expect("stop did not interrupt setup")
        .unwrap();
    assert!(matches!(result, TurnResult::Cancelled));
}

#[tokio::test]
async fn stop_interrupts_startup_and_initialize_timeout_restarts_worker() {
    let scenario = scenario_with(
        &[("MOCK_ACP_STALL_ONCE", "initialize")],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("peer-1");
    wait_log_contains(&scenario.log, "STALLED initialize").await;
    let pid = worker.status(&chat).pid.unwrap();
    let mut turn = worker.prompt(chat.clone(), "never-send".into());
    assert!(futures::poll!(&mut turn).is_pending());
    assert!(worker.cancel(chat.clone()).await.unwrap());
    expect_cancelled(turn).await;
    assert!(!worker.status(&chat).prompting);
    assert_eq!(worker.status(&chat).phase, WorkerPhase::Starting);

    // Advance only the worker's initialize deadline. Run the process
    // waits and the subsequent backoff with the real clock.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    wait_for_backoff(&worker, &chat).await;
    wait_pid_changes(&worker, &chat, pid).await;
    wait_pid_dead(pid).await;
    assert_eq!(
        completed(prompt(&worker, &chat, "later").await.unwrap()),
        "echo:later"
    );
    assert!(!read_log(&scenario.log).contains("never-send"));
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn stop_interrupts_session_setup_without_sending_the_prompt() {
    for method in ["session/new", "session/load", "session/set_config_option"] {
        let scenario = scenario_with(
            &[
                ("MOCK_ACP_STALL_ONCE", method),
                ("MOCK_ACP_ADVERTISE_MODEL", "1"),
            ],
            Some("mock-model-1"),
            PermissionMode::DenyAll,
        );
        let seed = (method == "session/load").then_some(("peer-1", "saved"));
        let (pool, _) = start_pool_preseeded(&scenario, seed).await;
        let worker = worker_of(&pool);
        let chat = chat_key("peer-1");
        let pid = wait_ready_pid(&worker, &chat).await;
        let mut turn = worker.prompt(chat.clone(), "never-send".into());
        let stalled = format!("STALLED {method}");
        tokio::select! {
            _ = &mut turn => panic!("turn ended before {method}"),
            () = wait_log_contains(&scenario.log, &stalled) => {}
        }
        assert!(worker.cancel(chat.clone()).await.unwrap());
        expect_cancelled(turn).await;
        assert!(!worker.status(&chat).prompting);
        assert!(!worker.cancel(chat.clone()).await.unwrap());
        assert_eq!(
            completed(prompt(&worker, &chat, "later").await.unwrap()),
            "echo:later"
        );
        assert_eq!(worker.status(&chat).pid, Some(pid));
        let log = read_log(&scenario.log);
        assert!(
            !log.contains("never-send") && !log.contains("\"session/cancel\""),
            "{log}"
        );
        assert_eq!(log.matches("\"session/prompt\"").count(), 1, "{log}");
        pool.shutdown().await.unwrap();
    }
}

struct PausedStore {
    store: Arc<dyn StateStore>,
    before_first_result: bool,
    paused: CancellationToken,
    release: CancellationToken,
}
impl StateStore for PausedStore {
    fn session_record(&self, key: &TurnKey) -> Result<Option<SessionRecord>> {
        self.store.session_record(key)
    }
    fn save_session(&self, record: SessionRecord) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.before_first_result && !record.empty {
                self.pause().await;
            }
            self.store.save_session(record).await?;
            if !self.before_first_result {
                self.pause().await;
            }
            Ok(())
        })
    }
    fn credentials(&self) -> Result<Option<state::WeixinCredentials>> {
        self.store.credentials()
    }
    fn save_credentials(&self, value: state::WeixinCredentials) -> BoxFuture<'_, Result<()>> {
        self.store.save_credentials(value)
    }
    fn sync(&self, account_id: &str) -> Result<state::WeixinSync> {
        self.store.sync(account_id)
    }
    fn save_sync(&self, account_id: String, value: state::WeixinSync) -> BoxFuture<'_, Result<()>> {
        self.store.save_sync(account_id, value)
    }
}

impl PausedStore {
    async fn start(s: &Scenario, before_first_result: bool) -> (Arc<dyn WorkerPool>, Arc<Self>) {
        let store = Arc::new(Self {
            store: state::open(&s.state_dir).await.unwrap(),
            before_first_result,
            paused: CancellationToken::new(),
            release: CancellationToken::new(),
        });
        let pool = acpclaw::acp::start(std::slice::from_ref(&s.agent), store.clone())
            .await
            .unwrap();
        (pool, store)
    }

    async fn pause(&self) {
        self.paused.cancel();
        self.release.cancelled().await;
    }
}

#[tokio::test]
async fn stop_during_session_save_keeps_memory_pending_for_next_prompt() {
    // Hold the save future just after the durable write, before the
    // worker can send the first prompt.
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, store) = PausedStore::start(&scenario, false).await;
    let worker = worker_of(&pool);
    let key = turn_key("peer-1");
    let mut turn = worker.prompt(key.chat.clone(), "never-send".into());
    tokio::select! {
        _ = &mut turn => panic!("prompt ended before the session was saved"),
        () = store.paused.cancelled() => {}
        _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("session save timed out"),
    }
    assert!(worker.cancel(key.chat.clone()).await.unwrap());
    store.release.cancel();
    expect_cancelled(turn).await;
    assert_eq!(
        completed(prompt(&worker, &key.chat, "next").await.unwrap()),
        "echo:next"
    );
    assert_eq!(
        store.session(&key).unwrap().unwrap().to_string(),
        session_of(&worker, &key.chat)
    );
    let log = read_log(&scenario.log);
    assert!(
        !log.contains("never-send") && !log.contains("\"session/load\""),
        "{log}"
    );
    assert_eq!(log.matches("<memory_context>").count(), 1, "{log}");
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn stop_unblocks_queued_new_and_model_commands_during_setup() {
    for (command, method) in [
        ("/new", "session/new"),
        ("/model", "session/load"),
        ("/model mock-model-1", "session/set_config_option"),
    ] {
        let scenario = scenario_with(
            &[
                ("MOCK_ACP_STALL_ONCE", method),
                ("MOCK_ACP_ADVERTISE_MODEL", "1"),
            ],
            None,
            PermissionMode::DenyAll,
        );
        let (pool, _) = start_pool_preseeded(&scenario, Some(("peer-1", "saved"))).await;
        let channel = CapturingChannel::new();
        let (tx, token, handle) = spawn_router(&scenario, pool.clone(), channel.clone());
        tx.send(inbound("1", command)).await.unwrap();
        wait_log_contains(&scenario.log, &format!("STALLED {method}")).await;
        tx.send(inbound("2", "queued")).await.unwrap();
        tx.send(inbound("3", "/stop")).await.unwrap();
        wait_captured(&channel, "echo:queued").await;
        assert_eq!(channel.texts(), ["cancelled current turn", "echo:queued"]);
        finish_router(token, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn ignored_cancel_restarts_only_after_grace_and_advances_fifo_without_replay() {
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("peer-1");
    let pid = wait_ready_pid(&worker, &chat).await;
    let channel = CapturingChannel::new();
    let (tx, token, handle) = spawn_router(&scenario, pool.clone(), channel.clone());
    let other = Arc::clone(&worker);
    let concurrent =
        tokio::spawn(async move { other.prompt(chat_key("other"), "block-other".into()).await });
    wait_log_contains(&scenario.log, "block-other").await;
    tx.send(inbound("1", "ignore-cancel")).await.unwrap();
    wait_log_contains(&scenario.log, "ignore-cancel").await;
    let session = session_of(&worker, &chat);
    tx.send(inbound("2", "queued")).await.unwrap();
    let stopped_at = Instant::now();
    tx.send(inbound("3", "/stop")).await.unwrap();
    wait_log_contains(&scenario.log, "\"session/cancel\"").await;
    wait_captured(&channel, "cancelled current turn").await;
    assert_eq!(worker.status(&chat).pid, Some(pid));
    assert!(!read_log(&scenario.log).contains("queued"));
    wait_captured(&channel, "echo:queued").await;
    assert!(stopped_at.elapsed() >= Duration::from_secs(3));
    assert_eq!(channel.texts(), ["cancelled current turn", "echo:queued"]);
    wait_pid_dead(pid).await;
    assert_ne!(worker.status(&chat).pid, Some(pid));
    assert_eq!(session_of(&worker, &chat), session);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), concurrent)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let log = read_log(&scenario.log);
    for text in [
        "ignore-cancel",
        "block-other",
        "queued",
        "\"session/cancel\"",
    ] {
        assert_eq!(log.matches(text).count(), 1, "{log}");
    }
    assert!(!transcripts(&scenario.home).contains("partial-before-hang"));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn router_stop_cancels_blocked_prompt_via_session_cancel() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("peer-1");
    let pid = wait_ready_pid(&worker, &chat).await;

    let channel = CapturingChannel::new();
    let (tx, token, handle) = spawn_router(&scenario, Arc::clone(&pool), Arc::clone(&channel));

    tx.send(inbound("m1", "block-this-turn")).await.unwrap();
    wait_log_contains(&scenario.log, "block-this-turn").await;
    // The prompt is genuinely in flight at the agent.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !worker.status(&chat).prompting {
        assert!(Instant::now() < deadline, "prompt never became prompting");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    tx.send(inbound("m2", "/stop")).await.unwrap();
    wait_captured(&channel, "cancelled current turn").await;
    wait_log_contains(&scenario.log, "\"session/cancel\"").await;

    // The next completed turn proves the FIFO released the stopped one.
    tx.send(inbound("m3", "after-stop")).await.unwrap();
    wait_captured(&channel, "echo:after-stop").await;
    assert_eq!(
        channel.texts(),
        ["cancelled current turn", "echo:after-stop"]
    );
    assert_eq!(worker.status(&chat).pid, Some(pid));

    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
    wait_pid_dead(pid).await;
}

#[tokio::test]
async fn permission_ask_private_round_trip() {
    let mut scenario = scenario_with(&[], None, PermissionMode::Ask);
    scenario.agent.session_scope = SessionScope::Shared;
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let (tx, token, handle) = router_allowed(
        &scenario,
        pool.clone(),
        vec![qq.clone()],
        vec![],
        Some(vec!["peer-1".into(), "peer-2".into()]),
    );
    let mut old = String::new();
    for (i, action, outcome) in [
        (1, "deny", "reject_once"),
        (2, "approve", "allow_once"),
        (3, "stop", "cancelled"),
    ] {
        let id = format!("m{i}");
        tx.send(inbound(&id, &format!("perm-{i}"))).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while qq.texts().len() < i * 2 - 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let notice = qq.texts().pop().unwrap();
        assert!(
            notice.contains("execute") && !notice.contains("SECRET"),
            "{notice}"
        );
        let code = notice
            .split_once("/approve ")
            .unwrap()
            .1
            .split_whitespace()
            .next()
            .unwrap();
        assert!(code.len() >= 12 && code != old);
        if i == 1 {
            for n in 0..4 {
                let mut wrong = inbound(&format!("wrong{n}"), &format!("/approve {code}"));
                match n {
                    0 => wrong.peer_id = "peer-2".into(),
                    1 => wrong.chat.chat_type = ChatType::Group,
                    2 => wrong.chat.chat_id = "other".into(),
                    _ => wrong.text.push('0'),
                }
                tx.send(wrong).await.unwrap();
            }
        } else {
            tx.send(inbound(&format!("replay{i}"), &format!("/approve {old}")))
                .await
                .unwrap();
        }
        old = code.into();
        if action == "stop" {
            tx.send(inbound("stop", "/stop")).await.unwrap();
            tx.send(inbound("late", &format!("/approve {code}")))
                .await
                .unwrap();
            wait_log_count(&scenario.log, "PERM-OUTCOME cancelled", 1).await;
            assert_eq!(
                read_log(&scenario.log)
                    .matches("PERM-OUTCOME allow_once")
                    .count(),
                1
            );
            break;
        }
        let mut answer = inbound(&format!("answer{i}"), &format!("/{action} {code}"));
        answer.quote = Some(format!("[引用: /deny {code}]"));
        tx.send(answer).await.unwrap();
        wait_captured(&qq, &format!("perm:{outcome};echo:perm-{i}")).await;
        let sent = qq.sent.lock().unwrap();
        for seq in 1..=2 {
            assert!(
                matches!(&sent[(i-1)*2+seq-1].reply_context,ReplyContext::Qqbot{msg_id,msg_seq} if msg_id==&id && *msg_seq==seq as u32)
            );
        }
    }
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn permission_ask_other_session_progresses() {
    let scenario = scenario_with(&[], None, PermissionMode::Ask);
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let (tx, token, handle) = router_allowed(
        &scenario,
        pool.clone(),
        vec![qq.clone()],
        vec![],
        Some(vec!["peer-1".into()]),
    );
    tx.send(inbound("1", "perm-wait")).await.unwrap();
    wait_captured(&qq, "/approve ").await;
    let worker = worker_of(&pool);
    assert_eq!(
        completed(
            prompt(&worker, &chat_key("other"), "parallel")
                .await
                .unwrap()
        ),
        "echo:parallel"
    );
    assert!(!qq.joined().contains("echo:perm-wait"));
    let old = qq
        .joined()
        .split_once("/approve ")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap()
        .to_owned();
    tx.send(inbound("2", "/stop")).await.unwrap();
    tx.send(inbound("3", &format!("/approve {old}")))
        .await
        .unwrap();
    wait_log_contains(&scenario.log, "PERM-OUTCOME cancelled").await;
    assert_eq!(
        completed(
            prompt(&worker, &chat_key("other"), "perm-direct")
                .await
                .unwrap()
        ),
        "perm:reject_once;echo:perm-direct"
    );
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn permission_ask_fails_closed() {
    for (owners, options, text) in [
        (None, "allow_once", "perm-open"),
        (Some(vec!["*".into()]), "allow_once", "perm-open"),
        (Some(vec!["peer-1".into()]), "allow_always", "perm-always"),
        (Some(vec!["peer-1".into()]), "allow_once", "perm-unknown"),
    ] {
        let scenario = scenario_with(
            &[("MOCK_ACP_PERM_OPTIONS", options)],
            None,
            PermissionMode::Ask,
        );
        let (pool, _) = start_pool(&scenario).await;
        let qq = CapturingChannel::new();
        let (tx, token, handle) =
            router_allowed(&scenario, pool.clone(), vec![qq.clone()], vec![], owners);
        tx.send(inbound("1", text)).await.unwrap();
        wait_captured(&qq, "perm:cancelled").await;
        assert_eq!(qq.texts().len(), 1);
        // No active collector owns the fabricated "unknown" session.
        assert_eq!(
            qq.joined().contains("未能完成审批"),
            text != "perm-unknown",
            "{}",
            qq.joined()
        );
        finish_router(token, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn permission_auto_approve_selects_allow_once() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;

    let text = completed(prompt(&worker, &chat, "perm-do-it").await.unwrap());
    assert_eq!(text, "perm:allow_once;echo:perm-do-it");
    wait_log_contains(&scenario.log, "PERM-OUTCOME allow_once").await;
    wait_log_contains(&scenario.log, "SEND session/request_permission").await;

    pool.shutdown().await.unwrap();
}

async fn perm_reply(extra_env: &[(&str, &str)], mode: PermissionMode, prompt_text: &str) -> String {
    let scenario = scenario_with(extra_env, None, mode);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;
    let text = completed(prompt(&worker, &chat, prompt_text).await.unwrap());
    pool.shutdown().await.unwrap();
    text
}

#[tokio::test]
async fn permission_deny_all_and_missing_choices() {
    // Deny-all prefers reject_once when offered.
    assert_eq!(
        perm_reply(&[], PermissionMode::DenyAll, "perm-x").await,
        "perm:reject_once;echo:perm-x"
    );
    // Auto-approve falls back to allow_always when allow_once is absent.
    assert_eq!(
        perm_reply(
            &[("MOCK_ACP_PERM_OPTIONS", "allow_always,reject_once")],
            PermissionMode::AutoApprove,
            "perm-y",
        )
        .await,
        "perm:allow_always;echo:perm-y"
    );
    // Deny-all falls back to reject_always when reject_once is absent.
    assert_eq!(
        perm_reply(
            &[("MOCK_ACP_PERM_OPTIONS", "allow_once,reject_always")],
            PermissionMode::DenyAll,
            "perm-z",
        )
        .await,
        "perm:reject_always;echo:perm-z"
    );
    // No matching choice at all is answered cancelled, in both modes.
    assert_eq!(
        perm_reply(
            &[("MOCK_ACP_PERM_OPTIONS", "allow_once,allow_always")],
            PermissionMode::DenyAll,
            "perm-w",
        )
        .await,
        "perm:cancelled;echo:perm-w"
    );
    assert_eq!(
        perm_reply(
            &[("MOCK_ACP_PERM_OPTIONS", "reject_once,reject_always")],
            PermissionMode::AutoApprove,
            "perm-v",
        )
        .await,
        "perm:cancelled;echo:perm-v"
    );
}

#[tokio::test]
async fn concurrent_sessions_are_separate_and_do_not_block_each_other() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat_a = chat_key("chat-a");
    let chat_b = chat_key("chat-b");
    wait_ready_pid(&worker, &chat_a).await;

    let worker_a = Arc::clone(&worker);
    let blocked = tokio::spawn(async move {
        worker_a
            .prompt(chat_key("chat-a"), "block-alpha".to_string())
            .await
    });
    wait_log_contains(&scenario.log, "block-alpha").await;

    // A normal prompt for another chat completes while chat-a is blocked:
    // no worker-wide lock is held across a prompt.
    let text = completed(prompt(&worker, &chat_b, "hello-beta").await.unwrap());
    assert_eq!(text, "echo:hello-beta");
    assert!(!blocked.is_finished(), "blocked prompt finished early");

    let session_a = session_of(&worker, &chat_a);
    let session_b = session_of(&worker, &chat_b);
    assert_ne!(session_a, session_b);

    assert!(worker.cancel(chat_a.clone()).await.unwrap());
    let result = tokio::time::timeout(Duration::from_secs(5), blocked)
        .await
        .expect("cancelled prompt timed out")
        .unwrap()
        .unwrap();
    assert!(matches!(result, TurnResult::Cancelled));

    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_setting_is_applied_once_and_unsupported_model_errors() {
    // Advertised model option containing the configured model: applied
    // exactly once via session/set_config_option at session establishment.
    let scenario = scenario_with(
        &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
        Some("mock-model-1"),
        PermissionMode::AutoApprove,
    );
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;

    assert_eq!(
        completed(prompt(&worker, &chat, "hello-model").await.unwrap()),
        "echo:hello-model"
    );
    assert_eq!(
        completed(prompt(&worker, &chat, "second").await.unwrap()),
        "echo:second"
    );
    let log = read_log(&scenario.log);
    assert_eq!(
        count_occurrences(&log, "\"session/set_config_option\""),
        1,
        "{log}"
    );
    assert!(log.contains("\"mock-model-1\""), "{log}");
    pool.shutdown().await.unwrap();

    // A missing choice and an agent without a selector are both errors.
    for (offer, model) in [("1", "nope-model"), ("0", "mock-model-1")] {
        let scenario = scenario_with(
            &[("MOCK_ACP_ADVERTISE_MODEL", offer)],
            Some(model),
            PermissionMode::AutoApprove,
        );
        let (pool, _) = start_pool(&scenario).await;
        let worker = worker_of(&pool);
        let chat = chat_key("chat-1");
        wait_ready_pid(&worker, &chat).await;
        let Err(error) = prompt(&worker, &chat, "hello").await else {
            panic!("unsupported model prompt should fail")
        };
        let message = format!("{error:#}");
        assert!(
            message.contains("model") && message.contains(model),
            "{message}"
        );
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn crash_fails_active_turn_once_then_restarts_and_loads_session() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");

    let pid1 = wait_ready_pid(&worker, &chat).await;
    assert_eq!(
        completed(prompt(&worker, &chat, "hello-before").await.unwrap()),
        "echo:hello-before"
    );
    let session1 = session_of(&worker, &chat);

    // The mock exits mid-turn without a prompt response: the active turn
    // fails exactly once (an error, not a replayed or cancelled turn).
    let crash = prompt(&worker, &chat, "crash-now").await;
    assert!(
        crash.is_err(),
        "crash prompt should fail, but completed as {}",
        match &crash {
            Ok(TurnResult::Completed(reply)) => format!("Completed({})", reply.text),
            Ok(TurnResult::Partial(text)) => format!("Partial({text})"),
            Ok(TurnResult::Cancelled) => "Cancelled".to_string(),
            Err(error) => format!("Err({error})"),
        }
    );

    // The supervisor restarts the child (new pid) after backoff.
    let pid2 = wait_pid_changes(&worker, &chat, pid1).await;
    assert_ne!(pid2, pid1);
    wait_log_contains(&scenario.log, &format!("READY pid={pid2}")).await;

    // Next turn lazily re-establishes the persisted session via
    // session/load; replay history from the load must not be echoed.
    let text = completed(prompt(&worker, &chat, "after-restart").await.unwrap());
    assert_eq!(text, "echo:after-restart");
    assert!(!text.contains("HISTORY-REPLAY"), "{text}");
    assert_eq!(session_of(&worker, &chat), session1);

    let log = read_log(&scenario.log);
    let load_lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("\"session/load\"") && line.contains(&session1))
        .collect();
    assert_eq!(load_lines.len(), 1, "{log}");
    assert_eq!(log.matches("<memory_context>").count(), 1);

    pool.shutdown().await.unwrap();
    wait_pid_dead(pid2).await;
}

#[tokio::test]
async fn failed_session_resume_is_disclosed_once_without_altering_the_transcript() {
    for option in [
        ("MOCK_ACP_LOAD_REJECT", "1"),
        ("MOCK_ACP_LOAD_SUPPORTED", "0"),
    ] {
        let s = scenario_with(&[option], None, PermissionMode::AutoApprove);
        let (pool, _) = start_pool_preseeded(&s, Some(("peer-1", "old"))).await;
        let qq = CapturingChannel::new();
        let (tx, stop, task) = spawn_router(&s, pool.clone(), qq.clone());
        for text in ["first", "second", "/new", "third"] {
            tx.send(inbound(text, text)).await.unwrap();
        }
        wait_captured(&qq, "echo:third").await;
        assert!(
            qq.texts()[0].contains("未能恢复") && qq.texts()[0].contains("echo:first"),
            "{:?}",
            qq.texts()
        );
        assert_eq!(qq.joined().matches("未能恢复").count(), 1);
        assert!(!read_log(&s.log).contains("未能恢复"));
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn incomplete_turn_preserves_partial_text_and_explains_why_it_stopped() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _) = start_pool(&s).await;
    let qq = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), qq.clone());
    for text in ["max_tokens", "max_turn_requests", "refusal", "after"] {
        tx.send(inbound(text, text)).await.unwrap();
        wait_captured(&qq, text).await;
    }
    wait_captured(&qq, "echo:after").await;
    for (i, reason) in ["max_tokens", "max_turn_requests", "refusal"]
        .iter()
        .enumerate()
    {
        let message = &qq.texts()[i];
        assert!(
            message.contains("partial-result") && message.contains(reason),
            "{message}"
        );
    }
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn first_partial_turn_is_logged_marks_session_used_and_allows_memory_save() {
    for reason in ["max_tokens", "max_turn_requests"] {
        let mut s = scenario_with(&[("MOCK_SAVE", "ok")], None, PermissionMode::AutoApprove);
        s.agent.save_memory_on_new = true;
        let (pool, store) = start_pool(&s).await;
        let channel = CapturingChannel::new();
        let (tx, stop, task) = spawn_router(&s, pool.clone(), channel.clone());
        tx.send(inbound("1", reason)).await.unwrap();
        wait_captured(&channel, "partial-result").await;
        let reply = channel.joined();
        assert!(
            reply.starts_with("partial-result\n") && reply.lines().last().unwrap().contains(reason),
            "{reply}"
        );
        assert!(transcripts(&s.home).contains(&reply));
        assert!(
            !store
                .session_record(&turn_key("peer-1"))
                .unwrap()
                .unwrap()
                .empty
        );
        tx.send(inbound("2", "/new")).await.unwrap();
        wait_captured(&channel, "new session started").await;
        assert_eq!(read_log(&s.log).matches("[Save memory]").count(), 1);
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn partial_turn_replaces_an_older_failed_reply_and_can_be_recovered_without_media() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(s.home.join("chart.png"), b"mock").unwrap();
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), channel.clone());
    for (id, text) in [("1", "earlier"), ("2", "limit-media")] {
        channel.fail_next.store(true, Ordering::SeqCst);
        tx.send(inbound(id, text)).await.unwrap();
        wait_log_contains(&s.log, &format!("{text}\"")).await;
        let barrier = format!("barrier-{id}");
        tx.send(inbound(&barrier, &barrier)).await.unwrap();
        wait_captured(&channel, &format!("echo:{barrier}")).await;
    }
    tx.send(inbound("3", "/last")).await.unwrap();
    wait_captured(&channel, "补领").await;
    let replies = channel.joined();
    assert!(
        replies.contains("partial-result") && replies.contains("max_tokens"),
        "{replies}"
    );
    for excluded in ["earlier", "file:", "chart.png", "MEDIA:"] {
        assert!(!replies.contains(excluded), "{replies}");
    }
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn scheduled_partial_reports_failure_and_delivers_body_without_interpreting_it() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(s.home.join("chart.png"), b"mock").unwrap();
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, task) = router_with(
        &s,
        pool.clone(),
        vec![channel.clone()],
        vec![unattended_job("limit-media", "")],
    );
    wait_captured(&channel, "定时任务").await;
    let replies = channel.joined();
    assert!(
        replies.contains("partial-result\nMEDIA:chart.png\n[SILENT]\n")
            && replies.contains("max_tokens"),
        "{replies}"
    );
    assert!(replies.contains("失败") && !replies.contains("file:"));
    assert!(transcripts(&s.home).contains("partial-result"));
    query_until(&tx, &channel, "/jobs", "nightly (test-agent): failed").await;
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_limit_remains_an_error_and_does_not_mark_a_new_session_used() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, store) = start_pool(&s).await;
    let w = worker_of(&pool);
    let result = prompt(&w, &chat_key("peer-1"), "limit-empty").await;
    assert!(result.err().unwrap().to_string().contains("max_tokens"));
    assert!(
        store
            .session_record(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .empty
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn agent_initiated_cancellation_and_empty_turn_do_not_silently_disappear() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _) = start_pool(&s).await;
    let qq = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), qq.clone());
    for (text, reply) in [
        ("agent-cancelled", "cancelled"),
        ("agent-empty", "未返回文本"),
        ("after", "echo:after"),
    ] {
        tx.send(inbound(text, text)).await.unwrap();
        wait_captured(&qq, reply).await;
    }
    assert_eq!(qq.texts().len(), 3, "{:?}", qq.texts());
    assert!(qq.texts()[0].contains("cancelled"));
    assert!(qq.texts()[1].contains("未返回文本"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn rejected_or_unsupported_load_falls_back_to_new_session() {
    for (env, attempted) in [
        (("MOCK_ACP_LOAD_REJECT", "1"), true),
        (("MOCK_ACP_LOAD_SUPPORTED", "0"), false),
    ] {
        let scenario = scenario_with(&[env], None, PermissionMode::AutoApprove);
        let (pool, store) = start_pool_preseeded(&scenario, Some(("chat-1", "sess-old"))).await;
        let worker = worker_of(&pool);
        let chat = chat_key("chat-1");
        wait_ready_pid(&worker, &chat).await;
        assert_eq!(
            completed(prompt(&worker, &chat, "hello").await.unwrap()),
            "echo:hello"
        );
        let log = read_log(&scenario.log);
        let new = log.find("\"session/new\"").expect("new session");
        let load = log.find("\"session/load\"");
        assert_eq!(load.is_some(), attempted, "{log}");
        assert!(load.is_none_or(|pos| pos < new), "{log}");
        assert_eq!(log.matches("<memory_context>").count(), 1);
        let id = session_of(&worker, &chat);
        assert_ne!(id, "sess-old");
        assert_eq!(
            store
                .session(&turn_key("chat-1"))
                .unwrap()
                .unwrap()
                .to_string(),
            id
        );
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn shutdown_kills_child_without_respawn_and_fails_new_prompts() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    let pid = wait_ready_pid(&worker, &chat).await;
    assert_eq!(
        completed(prompt(&worker, &chat, "hello").await.unwrap()),
        "echo:hello"
    );

    let worker_blocked = Arc::clone(&worker);
    let blocked = tokio::spawn(async move {
        worker_blocked
            .prompt(chat_key("chat-1"), "block-shutdown".to_string())
            .await
    });
    wait_log_contains(&scenario.log, "block-shutdown").await;

    pool.shutdown().await.unwrap();

    // The in-flight prompt ends promptly (cancelled or failed), the child
    // is gone, and no restart happens even past the first backoff delay.
    let blocked_result = tokio::time::timeout(Duration::from_secs(3), blocked)
        .await
        .expect("blocked prompt did not end on shutdown")
        .unwrap();
    assert!(
        !matches!(blocked_result, Ok(TurnResult::Completed(_))),
        "blocked prompt should not complete on shutdown"
    );
    wait_pid_dead(pid).await;
    assert_eq!(worker.status(&chat).phase, WorkerPhase::Stopping);

    let ready_count = count_occurrences(&read_log(&scenario.log), "READY pid=");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::time::resume();
    assert_eq!(
        count_occurrences(&read_log(&scenario.log), "READY pid="),
        ready_count,
        "worker respawned after shutdown"
    );
    assert!(!pid_alive(pid));

    // Shutdown is idempotent, and new prompts fail fast afterwards.
    pool.shutdown().await.unwrap();
    let late = tokio::time::timeout(
        Duration::from_secs(2),
        worker.prompt(chat.clone(), "late".to_string()),
    )
    .await
    .expect("post-shutdown prompt hung");
    assert!(late.is_err());
}

#[tokio::test]
async fn failed_initialize_retries_with_backoff_then_shutdown_stops_it() {
    let scenario = scenario_with(
        &[("MOCK_ACP_FAIL_INITIALIZE", "1")],
        None,
        PermissionMode::AutoApprove,
    );
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");

    // The child keeps being respawned (each generation logs READY before
    // its initialize fails) but the worker never becomes Ready.
    wait_log_count(&scenario.log, "READY pid=", 2).await;
    assert_ne!(worker.status(&chat).phase, WorkerPhase::Ready);

    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), pool.shutdown())
        .await
        .expect("shutdown did not interrupt startup/backoff promptly")
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "shutdown took {:?}",
        started.elapsed()
    );

    let ready_count = count_occurrences(&read_log(&scenario.log), "READY pid=");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::time::resume();
    assert_eq!(
        count_occurrences(&read_log(&scenario.log), "READY pid="),
        ready_count
    );

    for line in read_log(&scenario.log).lines() {
        if let Some(rest) = line.strip_prefix("READY pid=") {
            let pid: u32 = rest.split_whitespace().next().unwrap().parse().unwrap();
            assert!(!pid_alive(pid), "pid {pid} survived shutdown");
        }
    }
    assert_eq!(worker.status(&chat).phase, WorkerPhase::Stopping);
}

#[tokio::test]
async fn tool_boundaries_preserve_media_and_chunk_identity() {
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("media");
    let turn = |text| {
        let (worker, chat) = (&worker, &chat);
        async move {
            match prompt(worker, chat, text).await.unwrap() {
                TurnResult::Completed(reply) => reply,
                _ => panic!("{text} did not complete"),
            }
        }
    };
    // A tail with only a file is not a conclusion on its own.
    let reply = turn("tool-media").await;
    assert_eq!(reply.conclusion(), reply.text);
    let (text, files) = acpclaw::media::extract(&reply.text, &scenario.home);
    assert_eq!(text, "chart ready.");
    assert_eq!(files.len(), 1);
    // The call landed inside "hello", which must stay in one piece.
    let reply = turn("message-parts").await;
    assert_eq!(reply.text, "hello\nworld");
    assert_eq!(reply.conclusion(), "world");

    let reply = turn("tool-steps").await;
    assert_eq!(reply.conclusion().trim(), "All \ndone.");
    let history: String = std::fs::read_dir(scenario.home.join("conversations"))
        .unwrap()
        .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
        .collect();
    for step in ["Checking the config.", "Tests failed, fixing.", "done."] {
        assert!(
            reply.text.contains(step) && history.contains(step),
            "{step}"
        );
    }
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_turn_cannot_grant_late_permissions() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let task = tokio::spawn({
        let worker = worker.clone();
        async move { worker.prompt(chat_key("p"), "late-permission".into()).await }
    });
    wait_log_contains(&scenario.log, "late-permission").await;
    assert!(worker.cancel(chat_key("p")).await.unwrap());
    assert!(matches!(
        task.await.unwrap().unwrap(),
        TurnResult::Cancelled
    ));
    let log = read_log(&scenario.log);
    assert!(log.contains("PERM-OUTCOME cancelled"), "{log}");
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_replies_are_ordered_bounded_and_do_not_block_ingress() {
    #[derive(Default)]
    struct Slow {
        release: tokio::sync::Notify,
        starts: Mutex<Vec<String>>,
    }
    impl Channel for Slow {
        fn kind(&self) -> ChannelKind {
            ChannelKind::Weixin
        }
        fn max_chars(&self) -> NonZeroUsize {
            NonZeroUsize::new(4000).unwrap()
        }
        fn run(
            &self,
            _: mpsc::Sender<InboundMessage>,
            _: CancellationToken,
        ) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn send_chunk(&self, m: OutboundMessage) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                self.starts.lock().unwrap().push(m.text.clone());
                if m.text.starts_with("/help") {
                    self.release.notified().await;
                }
                Ok(())
            })
        }
    }
    let scenario = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&scenario).await;
    let wx = Arc::new(Slow::default());
    let qq = CapturingChannel::new();
    let (tx, token, handle) = router_with(
        &scenario,
        pool.clone(),
        vec![wx.clone(), qq.clone()],
        vec![],
    );
    for (id, text) in [("w1", "/help"), ("w2", "/status")] {
        let mut msg = inbound(id, text);
        msg.chat.channel = ChannelKind::Weixin;
        tx.send(msg).await.unwrap();
    }
    tx.send(inbound("q", "hello")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), wait_captured(&qq, "echo:hello"))
        .await
        .unwrap();
    assert_eq!(wx.starts.lock().unwrap().len(), 1);
    wx.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while wx.starts.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await
        }
    })
    .await
    .unwrap();
    assert!(wx.starts.lock().unwrap()[1].contains("phase:"));
    for i in 0..64 {
        let mut m = inbound(&format!("slow{i}"), "/help");
        m.chat.channel = ChannelKind::Weixin;
        m.chat.chat_id = i.to_string();
        tx.send(m).await.unwrap();
    }
    tx.send(inbound("q2", "still responsive")).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        wait_captured(&qq, "echo:still responsive"),
    )
    .await
    .unwrap();
    assert!(wx.starts.lock().unwrap().len() <= 18);
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

fn unattended_job(prompt: &str, settings: &str) -> ScheduleConfig {
    toml::from_str(&format!(
        r#"
name = "nightly"
agent = "test-agent"
every_secs = 1
deliver = {{channel="qqbot",chat_type="dm",chat_id="peer-1"}}
prompt = "{prompt}"
{settings}
"#
    ))
    .unwrap()
}

#[tokio::test]
async fn scheduled_delivery_never_consumes_chat_notices_or_repeats_storage_warnings() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(s.home.join("conversations"), "blocked").unwrap();
    let (pool, store) = start_pool(&s).await;
    save_session(&store, "peer-1", "old", Some("retired-model")).await;
    let channel = CapturingChannel::new();
    let (tx, stop, task) = router_with(
        &s,
        pool.clone(),
        vec![channel.clone()],
        vec![unattended_job("report", "")],
    );
    wait_captured(&channel, "echo:report").await;
    assert_eq!(channel.texts()[0], "echo:report");
    tx.send(inbound("1", "/status")).await.unwrap();
    wait_captured(&channel, "waiting:").await;
    tx.send(inbound("2", "first")).await.unwrap();
    wait_captured(&channel, "echo:first").await;
    tx.send(inbound("3", "second")).await.unwrap();
    wait_captured(&channel, "echo:second").await;
    let sent = channel.texts();
    let reply = |s: &str| sent.iter().find(|text| text.contains(s)).unwrap();
    assert!(reply("waiting:").contains("对话记录"));
    for warning in ["对话记录", "retired-model"] {
        assert!(reply("echo:first").contains(warning));
        assert!(!reply("echo:second").contains(warning));
        assert!(
            sent.iter()
                .filter(|text| text.contains("echo:report"))
                .all(|text| !text.contains(warning))
        );
    }
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn scheduled_silence_keeps_transcript_and_fallback_for_next_chat() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, store) = start_pool(&scenario).await;
    save_session(&store, "peer-1", "old", Some("retired-model")).await;
    let channel = CapturingChannel::new();
    let (tx, token, handle) = router_with(
        &scenario,
        pool.clone(),
        vec![channel.clone()],
        vec![unattended_job("silent-answer", "")],
    );
    wait_log_contains(&scenario.log, "silent-answer").await;
    query_until(&tx, &channel, "/jobs", "nightly (test-agent): silent").await;
    assert!(read_log(&scenario.log).contains("[SILENT]"));
    assert!(transcripts(&scenario.home).contains("assistant: result\n [SILENT]"));
    assert!(
        channel
            .sent
            .lock()
            .unwrap()
            .iter()
            .all(|m| matches!(m.reply_context, ReplyContext::Qqbot { .. }))
    );
    tx.send(inbound("2", "silent-answer")).await.unwrap();
    wait_captured(&channel, "retired-model").await;
    assert!(channel.joined().contains("[SILENT]"));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn ask_without_an_approver_uses_only_an_unambiguous_single_rejection() {
    for (options, outcome) in [
        ("allow_once,reject_once,reject_always", "reject_once"),
        ("allow_once,reject_always", "cancelled"),
        ("allow_once,reject_once,reject_once", "cancelled"),
    ] {
        let scenario = scenario_with(
            &[("MOCK_ACP_PERM_OPTIONS", options)],
            None,
            PermissionMode::Ask,
        );
        let (pool, _) = start_pool(&scenario).await;
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = router_allowed(
            &scenario,
            pool.clone(),
            vec![channel.clone()],
            vec![],
            Some(vec!["peer-1".into()]),
        );
        let mut msg = inbound("1", "perm-group");
        msg.chat.chat_type = ChatType::Group;
        tx.send(msg).await.unwrap();
        wait_captured(&channel, "echo:perm-group").await;
        let messages = channel.texts();
        assert_eq!(messages.len(), 1);
        assert!(messages[0].contains("未能完成审批") && !messages[0].contains("/approve"));
        assert_eq!(
            messages[0].lines().last().unwrap(),
            format!("perm:{outcome};echo:perm-group")
        );
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn unattended_ask_aborted_by_agent_reports_skips_and_keeps_one_shot_failure() {
    for (options, outcome) in [
        ("allow_once,reject_once", "reject_once"),
        ("allow_once", "cancelled"),
    ] {
        let scenario = scenario_with(
            &[("MOCK_ACP_PERM_OPTIONS", options)],
            None,
            PermissionMode::Ask,
        );
        let (pool, _) = start_pool(&scenario).await;
        let path = scenario.state_dir.join("reminders.json");
        let state = serde_json::json!({"last":1,"items":[{
            "id":1,"chat":chat_key("peer-1"),"peer":"peer-1","agent":AGENT,"source":"x",
            "text":"perm-abort","daily":false,"due":172800,"failed":false,"kind":"prompt"
        }]});
        fs::write(&path, state.to_string()).unwrap();
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&scenario, pool.clone(), channel.clone());
        wait_log_contains(&scenario.log, "PERM-OUTCOME").await;
        assert!(read_log(&scenario.log).contains(&format!("PERM-OUTCOME {outcome}")));
        wait_captured(&channel, "有 1 项操作因需要审批被跳过").await;
        assert!(channel.joined().contains("/reminders") && channel.joined().contains("失败"));
        tx.send(inbound("2", "/reminders")).await.unwrap();
        wait_captured(&channel, "执行失败").await;
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn scheduled_permissions_only_tighten_and_ask_counts_skips() {
    for (mode, settings) in [
        (
            PermissionMode::AutoApprove,
            "permission_mode = \"deny_all\"",
        ),
        (PermissionMode::Ask, ""),
    ] {
        let scenario = scenario_with(
            &[("MOCK_ACP_PERM_OPTIONS", "allow_once,reject_once")],
            None,
            mode,
        );
        let (pool, _) = start_pool(&scenario).await;
        let channel = CapturingChannel::new();
        let (tx, token, handle) = router_allowed(
            &scenario,
            pool.clone(),
            vec![channel.clone()],
            vec![unattended_job("perm", settings)],
            Some(vec!["peer-1".into()]),
        );
        wait_captured(&channel, "perm:").await;
        let text = channel.joined();
        assert!(
            !text.contains("/approve") && !text.contains("allow_once"),
            "{text}"
        );
        if mode == PermissionMode::Ask {
            assert!(text.contains("perm:reject_once"), "{text}");
            assert!(text.contains("有 1 项操作因需要审批被跳过"), "{text}");
        } else {
            assert!(text.contains("reject_once"));
            tx.send(inbound("1", "perm")).await.unwrap();
            wait_captured(&channel, "perm:allow_once").await;
        }
        finish_router(token, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn scheduled_crash_and_gate_failure_are_redacted_and_rate_limited_across_restart() {
    for (prompt, settings, reason) in [
        ("crash", "", "failed"),
        (
            "hello",
            r#"gate_command = ["/secret/missing"]"#,
            "gate error",
        ),
    ] {
        let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
        let (pool, _) = start_pool(&scenario).await;
        let mut previous = None;
        let finished_at = || {
            let json: serde_json::Value =
                serde_json::from_slice(&fs::read(scenario.state_dir.join("schedules.json")).ok()?)
                    .ok()?;
            let last = &json["nightly"]["last"];
            (last[1] == reason).then(|| last[0].as_u64()).flatten()
        };
        for round in 0..2 {
            let channel = CapturingChannel::new();
            let (tx, token, handle) = router_with(
                &scenario,
                pool.clone(),
                vec![channel.clone()],
                vec![unattended_job(prompt, settings)],
            );
            if round == 0 {
                wait_captured(&channel, reason).await;
                let text = channel.joined();
                assert!(
                    text.contains("nightly")
                        && text.contains("/jobs")
                        && text.chars().count() <= 300,
                    "{text}"
                );
                assert!(!text.contains("/secret") && !text.contains("partial"));
                assert!(matches!(
                    channel.sent.lock().unwrap()[0].reply_context,
                    ReplyContext::Proactive
                ));
                previous =
                    Some(finished_at().expect("failure must be durable before notification"));
            } else {
                // Wait for another finished occurrence, not the record just
                // restored from the previous run.
                let deadline = Instant::now() + Duration::from_secs(8);
                while finished_at() <= previous {
                    assert!(Instant::now() < deadline, "second failure did not finish");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                query_until(
                    &tx,
                    &channel,
                    "/jobs",
                    &format!("nightly (test-agent): {reason}"),
                )
                .await;
                assert!(
                    channel
                        .sent
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|m| matches!(m.reply_context, ReplyContext::Qqbot { .. }))
                );
            }
            finish_router(token, handle).await;
        }
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn scheduled_prompt_interrupted_by_another_chats_stop_is_reported_once() {
    let scenario = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, _) = start_pool(&scenario).await;
    let channel = CapturingChannel::new();
    let mut job = unattended_job("block-scheduled", "");
    job.deliver = chat_key("other");
    let (tx, token, handle) =
        router_with(&scenario, pool.clone(), vec![channel.clone()], vec![job]);
    wait_log_contains(&scenario.log, "block-scheduled").await;
    tx.send(inbound("h", "ignore-cancel")).await.unwrap();
    wait_log_contains(&scenario.log, "ignore-cancel").await;
    tx.send(inbound("s", "/stop")).await.unwrap();
    wait_captured(&channel, "cancelled current turn").await;
    wait_captured(&channel, "failed").await;
    let failure = channel
        .sent
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.text.contains("failed"))
        .map(|m| m.chat.clone())
        .collect::<Vec<_>>();
    assert_eq!(failure, [chat_key("other")]);
    assert!(!channel.joined().contains("partial-"));
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn approval_merges_tool_updates_masks_secrets_and_limits_untrusted_text() {
    let scenario = scenario_with(
        &[("MOCK_ACP_PERM_OPTIONS", "allow_once,reject_always")],
        None,
        PermissionMode::Ask,
    );
    let (pool, _) = start_pool(&scenario).await;
    let qq = CapturingChannel::new();
    let (tx, stop, handle) = router_allowed(
        &scenario,
        pool.clone(),
        vec![qq.clone()],
        vec![],
        Some(vec!["peer-1".into()]),
    );
    for (i, prompt) in ["perm-updates", "perm-long", "perm-very-long"]
        .iter()
        .enumerate()
    {
        tx.send(inbound(prompt, prompt)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while qq.texts().len() < i * 2 + 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let text = qq.texts().pop().unwrap();
        assert!(
            text.chars().count() <= 400 && text.contains("execute"),
            "{text}"
        );
        assert_eq!(text.lines().count(), 4, "{text}");
        for leak in [
            "STRAY",
            "URL_VALUE",
            "PRIVATE_VALUE",
            "PASSWORD_VALUE",
            "\u{202e}",
            "/approve fake",
        ] {
            assert!(!text.contains(leak), "{text}");
        }
        if i == 0 {
            for expected in [
                "Build docs",
                "cargo doc",
                "docs/file.md",
                "https://example.org/",
                "***",
            ] {
                assert!(text.contains(expected), "{text}");
            }
        } else {
            assert!(
                text.contains("已截断") && text.contains("个字符未显示"),
                "{text}"
            );
            if i == 1 {
                assert!(
                    text.contains("cargo doc") && text.contains("--token=***"),
                    "{text}"
                );
            } else {
                let shown = text.matches('界').count();
                assert!(shown > 200, "{text}");
                let count = 3000 - shown;
                assert!(
                    text.contains(&format!("后面还有 {count} 个字符未显示")),
                    "{text}"
                );
            }
        }
        let code = text.lines().find_map(|s| s.strip_prefix("/deny ")).unwrap();
        tx.send(inbound(&format!("deny{i}"), &format!("/deny {code}")))
            .await
            .unwrap();
        wait_captured(&qq, &format!("perm:cancelled;echo:{prompt}")).await;
    }
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_explains_denied_memory_save_without_exposing_a_permission_prompt() {
    for mode in [PermissionMode::Ask, PermissionMode::DenyAll] {
        let mut s = scenario_with(&[("MOCK_SAVE", "perm")], None, mode);
        s.agent.save_memory_on_new = true;
        let (pool, _) = start_pool(&s).await;
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
        tx.send(inbound("1", "hello")).await.unwrap();
        wait_captured(&channel, "echo:hello").await;
        tx.send(inbound("2", "/new")).await.unwrap();
        wait_captured(&channel, "new session started").await;
        assert!(
            channel.joined().contains("记忆未保存"),
            "{:?}",
            channel.texts()
        );
        assert!(!channel.joined().contains("/approve"));
        assert!(read_log(&s.log).contains("PERM-OUTCOME reject_once"));
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn save_memory_on_new_runs_on_nonempty_sessions_only_and_keeps_reply_private() {
    for behavior in ["ok", "fail", "block"] {
        let mut s = scenario_with(
            &[("MOCK_SAVE", behavior)],
            None,
            PermissionMode::AutoApprove,
        );
        s.agent.save_memory_on_new = true;
        let (pool, _) = start_pool(&s).await;
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
        tx.send(inbound("0", "/new")).await.unwrap();
        wait_captured(&channel, "new session started").await;
        tx.send(inbound("1", "hello")).await.unwrap();
        wait_captured(&channel, "echo:hello").await;
        assert!(!read_log(&s.log).contains("[Save memory]"));
        let old = session_of(&worker_of(&pool), &chat_key("peer-1"));
        tx.send(inbound("2", "/new")).await.unwrap();
        wait_log_contains(&s.log, "[Save memory]").await;
        if behavior == "block" {
            tx.send(inbound("3", "/stop")).await.unwrap();
            wait_captured(&channel, "cancelled current turn").await;
        }
        tx.send(inbound("4", "/new")).await.unwrap();
        tx.send(inbound("5", "next")).await.unwrap();
        wait_captured(&channel, "echo:next").await;
        let log = read_log(&s.log);
        assert_eq!(log.matches("[Save memory]").count(), 1, "{behavior}");
        assert!(
            log.lines()
                .any(|l| l.contains("[Save memory]") && l.contains(&old))
        );
        assert_eq!(log.matches("\"session/new\"").count(), 3);
        assert_eq!(channel.joined().matches("new session started").count(), 3);
        assert_eq!(
            channel.joined().contains("记忆未保存"),
            behavior != "ok",
            "{behavior}"
        );
        assert!(!channel.joined().contains("memory-internal"));
        assert!(!transcripts(&s.home).contains("[Save memory]"));
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn memory_save_after_reload_times_out_then_new_still_proceeds() {
    let mut s = scenario_with(&[("MOCK_SAVE", "block")], None, PermissionMode::DenyAll);
    s.agent.save_memory_on_new = true;
    let chat = chat_key("peer-1");
    let (pool, _) = start_pool(&s).await;
    worker_of(&pool)
        .prompt(chat.clone(), "hello".into())
        .await
        .unwrap();
    pool.shutdown().await.unwrap();

    let (pool, _) = start_pool(&s).await;
    let worker = worker_of(&pool);
    let reset = worker.new_session(chat.clone());
    tokio::pin!(reset);
    tokio::select! {
        result=&mut reset=>panic!("reset finished before saving: {result:?}"),
        ()=wait_log_contains(&s.log,"[Save memory]")=>{}
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(121)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), &mut reset)
        .await
        .unwrap()
        .unwrap();
    let log = read_log(&s.log);
    assert!(log.contains("\"session/load\"") && log.contains("\"session/cancel\""));
    pool.shutdown().await.unwrap();

    let (pool, _) = start_pool(&s).await;
    worker_of(&pool).new_session(chat).await.unwrap();
    assert_eq!(read_log(&s.log).matches("[Save memory]").count(), 1);
    pool.shutdown().await.unwrap();
}

#[allow(dead_code)]
mod support;

#[tokio::test]
async fn batched_images_quotes_and_download_errors_share_one_prompt_and_transcript() {
    let s = scenario_with(&[("MOCK_IMAGE", "1")], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
    let http = support::Http::bind().await;
    let mut msg = inbound("a", "");
    msg.quote = Some("photo quote".into());
    msg.attachments.push(acpclaw::types::InboundAttachment {
        filename: "photo.png".into(),
        content_type: Some("image/png".into()),
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        url: format!("{}/img", http.url).parse().unwrap(),
        aes_key: None,
    });
    let mut question = inbound("b", "what is this?");
    question.quote = Some("question quote".into());
    question.attachments = msg.attachments.clone();
    question.attachments[0].url = "about:invalid".parse().unwrap();
    tx.send(msg).await.unwrap();
    tx.send(question).await.unwrap();
    support::bounded(async {
        http.expect("GET /img")
            .await
            .raw(200, "Content-Type: image/png", b"abc")
            .await;
        wait_captured(&channel, "what is this?").await;
    })
    .await;
    let log = read_log(&s.log);
    assert_eq!(log.matches("\"session/prompt\"").count(), 1);
    let request = log
        .lines()
        .find(|s| s.contains("\"session/prompt\""))
        .unwrap();
    let req: serde_json::Value =
        serde_json::from_str(request.strip_prefix("RECV ").unwrap()).unwrap();
    assert_eq!(req["params"]["prompt"][1]["data"], "YWJj");
    let history = transcripts(&s.home);
    for text in [
        req["params"]["prompt"][0]["text"].as_str().unwrap(),
        &history,
    ] {
        let positions = [
            "photo quote",
            "[Attachment saved:",
            "question quote",
            "what is this?",
            "[Attachment could not be saved]",
        ]
        .map(|part| text.find(part).unwrap());
        assert!(positions.is_sorted(), "{text}");
    }
    assert!(channel.joined().contains("1 个附件未保存"));
    assert!(
        matches!(&channel.sent.lock().unwrap()[0].reply_context, ReplyContext::Qqbot{msg_id,..} if msg_id=="b")
    );
    resume::answer(&tx, &channel, "/new").await;
    let list = resume::answer(&tx, &channel, "/resume").await;
    assert!(
        list.contains("what is this?") && !list.contains("quote"),
        "{list}"
    );
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_images_require_capability_keep_paths_and_limit_size_and_count() {
    for image in ["1", "0"] {
        let s = scenario_with(&[("MOCK_IMAGE", image)], None, PermissionMode::DenyAll);
        let (pool, _) = start_pool(&s).await;
        let channel = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
        let http = support::Http::bind().await;
        let mut msg = inbound("1", "look");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for i in 0..7 {
            msg.attachments.push(acpclaw::types::InboundAttachment {
                filename: format!("photo{i}.png"),
                content_type: Some(if i == 0 { "text/plain" } else { "image/png" }.into()),
                client: client.clone(),
                url: format!("{}/{i}", http.url).parse().unwrap(),
                aes_key: None,
            });
        }
        tx.send(msg).await.unwrap();
        support::bounded(async {
            for i in 0..7 {
                let data = if i == 1 {
                    vec![0u8; 5 * 1024 * 1024 + 1]
                } else {
                    vec![i; 3]
                };
                http.expect(&format!("GET /{i}"))
                    .await
                    .raw(200, "Content-Type: image/png", &data)
                    .await;
            }
            wait_captured(&channel, "echo:look").await;
        })
        .await;
        let log = read_log(&s.log);
        let request = log
            .lines()
            .find(|l| l.contains("\"session/prompt\""))
            .unwrap();
        let req: serde_json::Value =
            serde_json::from_str(request.strip_prefix("RECV ").unwrap()).unwrap();
        let blocks = req["params"]["prompt"].as_array().unwrap();
        assert_eq!(
            blocks[0]["text"]
                .as_str()
                .unwrap()
                .matches("[Attachment saved:")
                .count(),
            7
        );
        assert_eq!(blocks.len(), if image == "1" { 5 } else { 1 });
        for (block, bytes) in blocks[1..].iter().zip(["AgIC", "AwMD", "BAQE", "BQUF"]) {
            assert_eq!(block["type"], "image");
            assert_eq!(block["mimeType"], "image/png");
            assert_eq!(block["data"], bytes);
        }
        assert_eq!(fs::read_dir(s.home.join(".inbox")).unwrap().count(), 7);
        assert!(!transcripts(&s.home).contains("AgIC"));
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn status_reports_current_plan_and_usage_without_crossing_shared_chats() {
    let mut s = scenario_with(&[], None, PermissionMode::DenyAll);
    s.agent.session_scope = SessionScope::Shared;
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
    tx.send(inbound("1", "block-plan")).await.unwrap();
    wait_log_contains(&s.log, "PLAN SENT").await;
    query_until(&tx, &channel, "/status", "usage: 321/4096").await;
    let status = channel.texts().pop().unwrap();
    for part in [
        "active: true",
        "turn: ",
        "channels: qqbot: running",
        "plan: 2/3 current step",
        "usage: 321/4096 tokens (0.00666 USD)",
    ] {
        assert!(status.contains(part), "{status}");
    }
    assert!(
        !status.contains("HIDDEN")
            && !status.contains("\n/approve")
            && !status.contains("old plan")
    );
    let mut other = inbound("foreign", "/status");
    other.chat.chat_id = "other".into();
    other.peer_id = "other".into();
    let before = channel.texts().len();
    tx.send(other).await.unwrap();
    support::bounded(async {
        while channel.texts().len() == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(!channel.texts().pop().unwrap().contains("current step"));
    tx.send(inbound("2", "/stop")).await.unwrap();
    wait_captured(&channel, "cancelled current turn").await;
    tx.send(inbound("3", "/new")).await.unwrap();
    wait_captured(&channel, "new session started").await;
    tx.send(inbound("4", "/status")).await.unwrap();
    wait_captured(&channel, "active: false").await;
    let last = channel.texts().pop().unwrap();
    assert!(!last.contains("plan:") && !last.contains("usage:") && !last.contains("turn:"));
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn stop_during_attachment_download_releases_queue_and_never_starts_prompt() {
    stop_download(SessionScope::PerChat).await;
}

#[tokio::test]
async fn shared_stop_cancels_an_active_download_from_another_chat() {
    stop_download(SessionScope::Shared).await;
}

async fn stop_download(scope: SessionScope) {
    let mut s = scenario_with(&[], None, PermissionMode::DenyAll);
    s.agent.session_scope = scope;
    let (pool, _) = start_pool(&s).await;
    let channel = CapturingChannel::new();
    let (tx, stop, handle) = spawn_router(&s, pool.clone(), channel.clone());
    let http = support::Http::bind().await;
    let mut msg = inbound("1", "download-first");
    msg.attachments.push(acpclaw::types::InboundAttachment {
        filename: "photo.jpg".into(),
        content_type: Some("image/jpeg".into()),
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        url: format!("{}/slow", http.url).parse().unwrap(),
        aes_key: None,
    });
    tx.send(msg).await.unwrap();
    let stalled = support::bounded(http.expect("GET /slow")).await;
    tx.send(inbound("2", "after-download")).await.unwrap();
    let mut cancel = inbound("3", "/stop");
    if scope == SessionScope::Shared {
        cancel.chat = chat_key("other");
        cancel.peer_id = "other".into();
    }
    tx.send(cancel).await.unwrap();
    tokio::select! {
        ()=wait_captured(&channel,"nothing to cancel")=>panic!("download was not cancellable"),
        ()=wait_captured(&channel,"cancelled current turn")=>{}
    }
    wait_captured(&channel, "echo:after-download").await;
    assert!(!read_log(&s.log).contains("download-first"));
    assert!(!s.home.join(".inbox").exists());
    drop(stalled);
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn attachment_writes_refuse_changed_workspace_symlinks() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let user = tmp.path().join("workspace");
    let redirected = tmp.path().join("outside");
    fs::create_dir(&redirected).unwrap();
    symlink(&redirected, &user).unwrap();
    let http = support::Http::bind().await;
    let attachment = acpclaw::types::InboundAttachment {
        filename: "photo.jpg".into(),
        content_type: None,
        aes_key: None,
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        url: format!("{}/photo", http.url).parse().unwrap(),
    };
    let (result, ()) = support::bounded(async {
        tokio::join!(attachment.save(&user), async {
            http.expect("GET /photo")
                .await
                .raw(200, "Content-Type: image/jpeg", b"data")
                .await
        })
    })
    .await;
    assert!(result.is_err());
    assert!(!redirected.join(".inbox").exists());
}

#[tokio::test]
async fn model_default_and_reset_remove_saved_override_without_replacing_the_chat() {
    for (configured, selected, expected, command) in [
        (None, "mock-model-1", "default-model", "/model default"),
        (
            Some("mock-model-1"),
            "default-model",
            "mock-model-1",
            "/model reset",
        ),
    ] {
        let s = scenario_with(
            &[
                ("MOCK_ACP_ADVERTISE_MODEL", "1"),
                ("MOCK_ACP_RESTORE_MODEL", "1"),
            ],
            configured,
            PermissionMode::DenyAll,
        );
        let (pool, store) = start_pool(&s).await;
        let key = chat_key("peer-1");
        let worker = worker_of(&pool);
        assert_eq!(
            worker
                .model(key.clone(), Some(selected.into()))
                .await
                .unwrap()
                .current,
            selected
        );
        let id = session_of(&worker, &key);
        assert_eq!(
            store
                .session_record(&turn_key("peer-1"))
                .unwrap()
                .unwrap()
                .model
                .as_deref(),
            Some(selected)
        );
        pool.shutdown().await.unwrap();
        let (pool, store) = start_pool(&s).await;
        let ch = CapturingChannel::new();
        let (tx, stop, handle) = spawn_router(&s, pool.clone(), ch.clone());
        for (i, cmd) in [command, "/models", "after"].iter().enumerate() {
            tx.send(inbound(&i.to_string(), cmd)).await.unwrap();
        }
        wait_captured(&ch, "echo:after").await;
        assert!(ch.texts()[0].contains(expected), "{:?}", ch.texts());
        assert!(ch.texts()[1].contains(&format!("current model: {expected}")));
        let record = store.session_record(&turn_key("peer-1")).unwrap().unwrap();
        assert_eq!(record.session_id.to_string(), id);
        assert_eq!(record.model, None);
        assert_eq!(read_log(&s.log).matches("\"session/new\"").count(), 1);
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn model_default_recovers_legacy_override_when_load_keeps_the_selection() {
    let s = scenario_with(
        &[
            ("MOCK_ACP_ADVERTISE_MODEL", "1"),
            ("MOCK_ACP_RESTORE_MODEL", "1"),
        ],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, store) = start_pool_preseeded(&s, Some(("peer-1", "saved"))).await;
    let key = turn_key("peer-1");
    let mut record = store.session_record(&key).unwrap().unwrap();
    record.model = Some("mock-model-1".into());
    store.save_session(record).await.unwrap();
    let info = worker_of(&pool)
        .model(chat_key("peer-1"), Some("default".into()))
        .await
        .unwrap();
    assert_eq!(info.current, "default-model");
    let record = store.session_record(&key).unwrap().unwrap();
    assert_eq!(record.session_id.to_string(), "saved");
    assert_eq!(record.model, None);
    assert!(!read_log(&s.log).contains("\"session/prompt\""));
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn openclaw_approval_requires_exact_code_once_and_refuses_persistent_grants() {
    let s = scenario_with(&[], None, PermissionMode::Ask);
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, handle) = router_allowed(
        &s,
        pool.clone(),
        vec![ch.clone()],
        vec![],
        Some(vec!["peer-1".into(), "peer-2".into()]),
    );
    for (i, decision, outcome) in [(1, "deny", "reject_once"), (2, "allow-once", "allow_once")] {
        let prompt = format!("perm-open-{i}");
        let before = ch.texts().len();
        tx.send(inbound(&prompt, &prompt)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while ch.texts().len() == before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let notice = ch.texts().pop().unwrap();
        let code = notice
            .lines()
            .find_map(|line| line.strip_prefix("/approve "))
            .unwrap();
        if i == 1 {
            for (n, attempt) in [
                "/approve",
                "/deny",
                "/approve session",
                "/approve always",
                "/approve allow-always",
                "/approve $code allow-always",
                "/approve $code always",
                "/approve $code session",
                "/approve $code allow-once extra",
                "/approve $code\nallow-once",
                "/approve $code yes",
                "/approve not-a-code yes",
            ]
            .iter()
            .enumerate()
            {
                tx.send(inbound(&n.to_string(), &attempt.replace("$code", code)))
                    .await
                    .unwrap();
            }
            for n in 0..3 {
                let mut wrong =
                    inbound(&format!("wrong{n}"), &format!("/approve {code} allow-once"));
                match n {
                    0 => wrong.peer_id = "peer-2".into(),
                    1 => wrong.chat.chat_type = ChatType::Group,
                    _ => wrong.chat.chat_id = "other".into(),
                }
                tx.send(wrong).await.unwrap();
            }
            tx.send(inbound("status", "/status")).await.unwrap();
            wait_captured(&ch, "waiting:").await;
            let replies = ch.texts();
            let usage: Vec<_> = replies.iter().filter(|s| s.contains("用法")).collect();
            assert_eq!(usage.len(), 6, "{replies:?}");
            assert!(usage.iter().all(|s| *s == usage[0] && !s.contains(code)));
            assert_eq!(ch.joined().matches("不提供永久授权").count(), 6);
            assert!(!read_log(&s.log).contains("PERM-OUTCOME"));
        }
        tx.send(inbound(
            &format!("answer{i}"),
            &format!("/approve {code} {decision}"),
        ))
        .await
        .unwrap();
        wait_captured(&ch, &format!("perm:{outcome};echo:{prompt}")).await;
    }
    assert_eq!(read_log(&s.log).matches("PERM-OUTCOME").count(), 2);
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_literal_default_wins_when_advertised_but_reset_always_removes_override() {
    let s = scenario_with(
        &[
            ("MOCK_ACP_ADVERTISE_MODEL", "1"),
            ("MOCK_ACP_LITERAL_DEFAULT", "1"),
        ],
        Some("opus"),
        PermissionMode::DenyAll,
    );
    let (pool, store) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    tx.send(inbound("1", "/model default")).await.unwrap();
    tx.send(inbound("2", "selected")).await.unwrap();
    wait_captured(&ch, "echo:selected").await;
    let selected = || {
        store
            .session_record(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .model
    };
    assert_eq!(selected().as_deref(), Some("default"), "{:?}", ch.texts());
    assert_eq!(ch.texts()[0], "model set to default");
    tx.send(inbound("3", "/model reset")).await.unwrap();
    tx.send(inbound("4", "reset-done")).await.unwrap();
    wait_captured(&ch, "echo:reset-done").await;
    assert_eq!(selected(), None);
    assert_eq!(ch.texts()[2], "model set to opus");
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

mod weixin_progress {
    use super::*;
    use serde_json::{Value, json};
    use support::{Http, Request, bounded};

    async fn start(
        s: &Scenario,
        enabled: bool,
        scheduled: bool,
    ) -> (Http, Arc<dyn WorkerPool>, RouterHandle) {
        let http = Http::bind().await;
        let mut cfg: Config = toml::from_str(&format!(
            r#"
            agents = []
            default_agent = "{AGENT}"
            [channels.weixin]
            enabled = true
            base_url = "{}"
            token = "test-only"
            account_id = "test-bot"
            {}
        "#,
            http.url,
            if enabled { "tool_progress = true" } else { "" }
        ))
        .unwrap();
        let (pool, store) = start_pool(s).await;
        cfg.state_dir = s.state_dir.clone();
        cfg.agents.push(s.agent.clone());
        if scheduled {
            let mut job = unattended_job("wx-progress", "");
            job.deliver.channel = ChannelKind::Weixin;
            cfg.schedules.push(job);
        }
        let channel = acpclaw::channels::weixin::build(cfg.channels.weixin.clone(), store).unwrap();
        let handle = start_router(cfg, pool.clone(), vec![channel]);
        (http, pool, handle)
    }

    fn message(id: &str, text: &str) -> InboundMessage {
        let mut msg = inbound(id, text);
        msg.chat.channel = ChannelKind::Weixin;
        msg.reply_context = Some(ReplyContext::Weixin {
            run_id: None,
            context_token: Some("reply-context".into()),
        });
        msg
    }

    async fn next(http: &Http) -> Request {
        bounded(async {
            loop {
                let r = http.accept().await;
                match r.target.as_str() {
                    "POST /ilink/bot/getconfig" => {
                        r.reply(200, json!({"ret":0,"typing_ticket":"ticket"}))
                            .await
                    }
                    "POST /ilink/bot/sendtyping" => r.reply(200, json!({"ret":0})).await,
                    "POST /ilink/bot/sendmessage" => return r,
                    _ => panic!("unexpected {}", r.target),
                }
            }
        })
        .await
    }

    fn check_final(r: &Request, run: &Value) {
        let msg = &r.body["msg"];
        assert_eq!(&msg["run_id"], run);
        assert_eq!(
            msg["item_list"],
            json!([{"type":1,"text_item":{"text":"final answer"}}])
        );
    }

    #[tokio::test]
    async fn bounded_categories_use_fresh_run_and_call_ids_with_results() {
        let s = scenario_with(&[], None, PermissionMode::DenyAll);
        let (http, pool, (tx, stop, task)) = start(&s, true, false).await;
        tx.send(message("1", "wx-progress-wait")).await.unwrap();
        let mut run = Value::Null;
        let mut ids = Vec::new();
        for (i, category) in ["读取", "执行", "搜索"].iter().enumerate() {
            for done in [false, true] {
                let req = next(&http).await;
                let msg = &req.body["msg"];
                assert!(!msg.to_string().contains("PRIVATE"));
                assert_eq!(msg["to_user_id"], "peer-1");
                assert_eq!(msg["context_token"], "reply-context");
                if run.is_null() {
                    run = msg["run_id"].clone();
                }
                uuid::Uuid::parse_str(run.as_str().unwrap()).unwrap();
                assert_eq!(msg["run_id"], run);
                let item = &msg["item_list"][0];
                let time = item["create_time_ms"].as_u64().unwrap();
                let event = if done {
                    "tool_call_result_item"
                } else {
                    "tool_call_start_item"
                };
                let id = &item[event]["tool_call_id"];
                assert!(!id.as_str().unwrap().is_empty());
                if !done {
                    assert!(!ids.contains(id));
                    ids.push(id.clone());
                }
                let mut payload = json!({"tool_name":category,"tool_call_id":ids[i]});
                if done {
                    payload["status"] = json!(if i == 1 { "failed" } else { "completed" });
                }
                assert_eq!(
                    msg["item_list"],
                    json!([{"type":if done {12}else{11},"is_completed":done,"create_time_ms":time,(event):payload}])
                );
                req.reply(200, json!({"ret":0})).await;
            }
        }
        fs::write(s.home.join("release-progress"), "").unwrap();
        let req = next(&http).await;
        check_final(&req, &run);
        req.reply(200, json!({"ret":0})).await;
        tx.send(message("2", "wx-text")).await.unwrap();
        let req = next(&http).await;
        assert_ne!(req.body["msg"]["run_id"], run);
        assert_eq!(
            req.body["msg"]["item_list"][0]["text_item"]["text"],
            "echo:wx-text"
        );
        req.reply(200, json!({"ret":0})).await;
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn slow_or_rejected_progress_never_holds_up_or_follows_the_answer() {
        for stalled in [true, false] {
            let s = scenario_with(&[], None, PermissionMode::DenyAll);
            let (http, pool, (tx, stop, task)) = start(&s, true, false).await;
            tx.send(message("1", "wx-progress-wait")).await.unwrap();
            let progress = next(&http).await;
            let run = progress.body["msg"]["run_id"].clone();
            assert_eq!(progress.body["msg"]["item_list"][0]["type"], 11);
            let held = if stalled {
                Some(progress)
            } else {
                progress.reply(200, json!({"ret":-2})).await;
                None
            };
            fs::write(s.home.join("release-progress"), "").unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(1), next(&http))
                .await
                .unwrap();
            check_final(&reply, &run);
            reply.reply(200, json!({"ret":0})).await;
            drop(held);
            tx.send(message("2", "wx-text")).await.unwrap();
            let reply = next(&http).await;
            assert_eq!(
                reply.body["msg"]["item_list"][0]["text_item"]["text"],
                "echo:wx-text"
            );
            reply.reply(200, json!({"ret":0})).await;
            finish_router(stop, task).await;
            pool.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn stop_discards_queued_progress_during_cancel_grace() {
        let s = scenario_with(&[], None, PermissionMode::DenyAll);
        let (http, pool, (tx, stop, task)) = start(&s, true, false).await;
        tx.send(message("1", "wx-progress-wait")).await.unwrap();
        let held = next(&http).await;
        assert_eq!(held.body["msg"]["item_list"][0]["type"], 11);
        tx.send(message("2", "/stop")).await.unwrap();
        let ack = next(&http).await;
        assert_eq!(
            ack.body["msg"]["item_list"][0]["text_item"]["text"],
            "cancelled current turn"
        );
        ack.reply(200, json!({"ret":0})).await;
        held.reply(200, json!({"ret":0})).await;
        // The worker is still waiting for the agent to acknowledge session/cancel.
        assert!(
            tokio::time::timeout(Duration::from_millis(150), next(&http))
                .await
                .is_err()
        );
        fs::write(s.home.join("release-progress"), "").unwrap();
        tx.send(message("3", "wx-text")).await.unwrap();
        let req = next(&http).await;
        assert_eq!(
            req.body["msg"]["item_list"][0]["text_item"]["text"],
            "echo:wx-text"
        );
        req.reply(200, json!({"ret":0})).await;
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn disabled_group_and_scheduled_turns_never_send_tool_items() {
        for (enabled, scheduled) in [(false, false), (true, false), (true, true)] {
            let s = scenario_with(&[], None, PermissionMode::DenyAll);
            let (http, pool, (tx, stop, task)) = start(&s, enabled, scheduled).await;
            if !scheduled {
                let mut msg = message("1", "wx-progress");
                if enabled {
                    msg.chat.chat_type = ChatType::Group;
                }
                tx.send(msg).await.unwrap();
            }
            let r = next(&http).await;
            check_final(&r, &Value::Null);
            assert!(r.body["msg"].get("run_id").is_none());
            r.reply(200, json!({"ret":0})).await;
            finish_router(stop, task).await;
            pool.shutdown().await.unwrap();
        }
    }
}
