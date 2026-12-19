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
    let store = state::open(&scenario.state_dir).await.unwrap();
    let pool = acpclaw::acp::start(std::slice::from_ref(&scenario.agent), Arc::clone(&store))
        .await
        .unwrap();
    (pool, store)
}

async fn start_pool_preseeded(
    scenario: &Scenario,
    preseed: Option<(&str, &str)>,
) -> (Arc<dyn WorkerPool>, Arc<dyn StateStore>) {
    let store = state::open(&scenario.state_dir).await.unwrap();
    if let Some((chat_id, session_id)) = preseed {
        store
            .save_session(SessionRecord {
                model: None,
                key: turn_key(chat_id),
                session_id: SessionId::new(session_id),
            })
            .await
            .unwrap();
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
        TurnResult::Completed(text) => text,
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
            sent: Mutex::new(Vec::new()),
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

    fn send_chunk(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.sent.lock().unwrap().push(message);
            Ok(())
        })
    }
}

fn inbound(msg_id: &str, text: &str) -> InboundMessage {
    InboundMessage {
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
        schedules,
        log_level: "info".to_string(),
        state_dir: scenario.state_dir.clone(),
        default_agent: Some(AGENT.to_string()),
        agents: vec![scenario.agent.clone()],
        channels: settings,
    };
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
    assert!(log.contains("UTC | weixin\nuser: hello\nassistant: echo:hello"));
    assert!(log.contains("UTC | qqbot\nuser: queued\nassistant: echo:queued"));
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
    assert!(wx.sent.lock().unwrap().iter().all(|msg| msg.chat.chat_id=="wx-user" && matches!(&msg.reply_context,ReplyContext::Weixin{context_token:Some(t)} if t=="wx-token")));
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
    tokio::time::timeout(Duration::from_secs(5), async {
        for i in 0.. {
            tx.send(inbound(&format!("jobs-{i}"), "/jobs"))
                .await
                .unwrap();
            tx.send(inbound(&format!("status-{i}"), "/status"))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            if qq.joined().contains("waiting: 1")
                && qq.joined().contains("missing (test-agent): gated")
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!read_log(&scenario.log).contains("job-ready"));
    tx.send(inbound("2", "/stop")).await.unwrap();
    wait_captured(&qq, "echo:job-ready").await;
    assert!(transcripts(&scenario.home).contains("user: job-ready\nassistant: echo:job-ready"));
    tx.send(inbound("3", "/jobs")).await.unwrap();
    wait_captured(&qq, "ready (test-agent): ok (").await;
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

    // The cancelled turn produces no echo reply; the queue then advances.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !channel.joined().contains("echo:block"),
        "{:?}",
        channel.texts()
    );
    tx.send(inbound("m3", "after-stop")).await.unwrap();
    wait_captured(&channel, "echo:after-stop").await;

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
        (1, "deny", "cancelled"),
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
                    _ => wrong.text.push_str(" extra"),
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
            wait_log_count(&scenario.log, "PERM-OUTCOME cancelled", 2).await;
            assert_eq!(
                read_log(&scenario.log)
                    .matches("PERM-OUTCOME allow_once")
                    .count(),
                1
            );
            break;
        }
        tx.send(inbound(&format!("answer{i}"), &format!("/{action} {code}")))
            .await
            .unwrap();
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
        "perm:cancelled;echo:perm-direct"
    );
    finish_router(token, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn permission_ask_fails_closed() {
    for (owners, options, text) in [
        (None, "allow_once", "perm-open"),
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
    tokio::time::sleep(Duration::from_millis(50)).await;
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

    // Configured model is not among the advertised choices: explicit error.
    let scenario = scenario_with(
        &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
        Some("nope-model"),
        PermissionMode::AutoApprove,
    );
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;
    let error = match prompt(&worker, &chat, "hello").await {
        Err(error) => error,
        Ok(_) => panic!("unsupported model prompt should fail"),
    };
    let message = format!("{error:#}");
    assert!(message.contains("model"), "{message}");
    assert!(message.contains("nope-model"), "{message}");
    pool.shutdown().await.unwrap();

    // No model option advertised at all: also an explicit error.
    let scenario = scenario_with(&[], Some("mock-model-1"), PermissionMode::AutoApprove);
    let (pool, _store) = start_pool(&scenario).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;
    let error = match prompt(&worker, &chat, "hello").await {
        Err(error) => error,
        Ok(_) => panic!("unsupported model prompt should fail"),
    };
    let message = format!("{error:#}");
    assert!(message.contains("model"), "{message}");
    pool.shutdown().await.unwrap();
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
            Ok(TurnResult::Completed(text)) => format!("Completed({text})"),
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
async fn rejected_or_unsupported_load_falls_back_to_new_session() {
    // Rejected load: advertised but erroring -> session/new fallback.
    let scenario = scenario_with(
        &[("MOCK_ACP_LOAD_REJECT", "1")],
        None,
        PermissionMode::AutoApprove,
    );
    let (pool, store) = start_pool_preseeded(&scenario, Some(("chat-1", "sess-old-123"))).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;

    assert_eq!(
        completed(prompt(&worker, &chat, "hello").await.unwrap()),
        "echo:hello"
    );
    let log = read_log(&scenario.log);
    let load_pos = log.find("\"session/load\"").expect("load attempted");
    let new_pos = log.find("\"session/new\"").expect("new fallback");
    assert!(load_pos < new_pos, "{log}");
    assert_eq!(log.matches("<memory_context>").count(), 1);
    let session = session_of(&worker, &chat);
    assert_ne!(session, "sess-old-123");
    assert_eq!(
        store
            .session(&turn_key("chat-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        session
    );
    pool.shutdown().await.unwrap();

    // Unsupported load: never attempted, straight to session/new.
    let scenario = scenario_with(
        &[("MOCK_ACP_LOAD_SUPPORTED", "0")],
        None,
        PermissionMode::AutoApprove,
    );
    let (pool, store) = start_pool_preseeded(&scenario, Some(("chat-1", "sess-old-456"))).await;
    let worker = worker_of(&pool);
    let chat = chat_key("chat-1");
    wait_ready_pid(&worker, &chat).await;

    assert_eq!(
        completed(prompt(&worker, &chat, "hello").await.unwrap()),
        "echo:hello"
    );
    let log = read_log(&scenario.log);
    assert!(!log.contains("\"session/load\""), "{log}");
    assert!(log.contains("\"session/new\""), "{log}");
    let session = session_of(&worker, &chat);
    assert_ne!(session, "sess-old-456");
    assert_eq!(
        store
            .session(&turn_key("chat-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        session
    );
    pool.shutdown().await.unwrap();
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
    tokio::time::sleep(Duration::from_millis(1300)).await;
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
    tokio::time::sleep(Duration::from_millis(1200)).await;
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
