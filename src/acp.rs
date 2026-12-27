//! Resident ACP workers: one supervised stdio child per configured agent,
//! kept alive across chats and restarted with backoff after a crash.

mod preview;
pub use preview::ApprovalDetails;
pub(crate) use preview::clean_summary;
mod transport;
mod worker;

use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::BoxFuture;
use agent_client_protocol::schema::v1::{SessionId, ToolCallId, ToolCallStatus, ToolKind};
use anyhow::Result;

use crate::config::{AgentConfig, Channels};
use crate::state::StateStore;
use crate::types::ChatKey;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerPhase {
    Starting,
    Ready,
    Backoff,
    Stopping,
}

pub struct WorkerStatus {
    pub plan: Option<String>,
    pub usage: Option<String>,
    pub phase: WorkerPhase,
    pub pid: Option<u32>,
    pub uptime: Option<Duration>,
    pub session_id: Option<SessionId>,
    pub prompting: bool,
}

/// Agent text from one turn, including what it said between tool calls.
#[derive(Debug, Default)]
pub struct Reply {
    pub text: String,
    /// Offsets where text resumed after a new tool call.
    steps: Vec<usize>,
}

impl Reply {
    pub(crate) fn push(&mut self, text: &str, boundary: bool, step: bool) {
        if (boundary || step)
            && !self.text.is_empty()
            && !self.text.ends_with('\n')
            && !text.starts_with('\n')
        {
            self.text.push('\n');
        }
        if step {
            self.steps.push(self.text.len());
        }
        self.text.push_str(text);
    }

    /// Text since the last tool call. A tail that is blank or only sends
    /// files says nothing, so step back to the latest one with a body.
    pub fn conclusion(&self) -> &str {
        self.conclusion_with_hint().0
    }

    pub(crate) fn conclusion_with_hint(&self) -> (&str, bool) {
        // Measure each step once, including the text before the first tool.
        let mut end = self.text.len();
        let mut steps = self.steps.iter().rev().copied().chain([0]).map(|start| {
            let len = crate::media::body_len(&self.text[start..end]);
            end = start;
            (start, len)
        });
        match steps.find(|&(_, len)| len > 0) {
            Some((start, len)) => (&self.text[start..], steps.any(|(_, n)| n > len)),
            None => (&self.text, false),
        }
    }
}

impl From<String> for Reply {
    fn from(text: String) -> Self {
        Self {
            text,
            steps: Vec::new(),
        }
    }
}

pub enum TurnResult {
    Completed(Reply),
    /// Limit reached with useful text. Never execute directives from this body.
    Partial(String),
    Cancelled,
}

/// Cancellation of a queued session command has no reply of its
/// own. The router already acknowledged /stop.
#[derive(Debug)]
pub(crate) struct TurnCancelled;

impl std::fmt::Display for TurnCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("turn cancelled")
    }
}

impl std::error::Error for TurnCancelled {}

#[derive(Clone, Debug)]
pub struct ModelInfo {
    pub current: String,
    pub choices: Vec<String>,
    pub config_id: agent_client_protocol::schema::v1::SessionConfigId,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ApprovalDecision {
    Allow,
    Deny,
    Cancelled,
}

pub type Approval = Arc<
    dyn Fn(ApprovalDetails) -> futures::future::BoxFuture<'static, ApprovalDecision> + Send + Sync,
>;

#[derive(Clone, Default)]
pub(crate) struct Scheduled {
    pub permission_mode: Option<crate::config::PermissionMode>,
    pub skipped: Arc<std::sync::atomic::AtomicUsize>,
}

/// Only an initial tool call supplies a kind. Updates can complete that call by ID.
pub type ToolObserver =
    Box<dyn FnMut(&ToolCallId, Option<ToolKind>, Option<ToolCallStatus>) + Send + Sync>;

#[derive(Default)]
pub struct PromptContext {
    pub(crate) title_start: usize,
    pub(crate) shutdown: tokio_util::sync::CancellationToken,
    pub(crate) progress: Option<ToolObserver>,
    pub(crate) saving_memory: bool,
    pub(crate) images: Vec<crate::media::PromptImage>,
    pub(crate) sender: Option<String>,
    pub(crate) tools: Option<crate::mcp::Handler>,
    pub(crate) scheduled: Option<Scheduled>,
    pub(crate) approval: Option<Approval>,
}

pub struct SessionReset {
    pub session_id: SessionId,
    pub memory_failed: bool,
}

/// Stable handle across child restarts. The router owns per-session ordering.
pub trait ResidentWorker: Send + Sync {
    fn prompt_with_context(
        &self,
        chat: ChatKey,
        text: String,
        context: PromptContext,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        self.prompt_with_approval(chat, text, context.approval)
    }
    fn prompt_with_approval(
        &self,
        chat: ChatKey,
        text: String,
        _approval: Option<Approval>,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        self.prompt(chat, text)
    }
    fn model(&self, _chat: ChatKey, _id: Option<String>) -> BoxFuture<'_, Result<ModelInfo>> {
        Box::pin(async { anyhow::bail!("model selection unsupported by this worker") })
    }
    fn resume<'a>(
        &'a self,
        _chat: ChatKey,
        _number: Option<usize>,
        _timezone: &'a str,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async { anyhow::bail!("当前 agent 不支持恢复会话。") })
    }
    fn storage_warnings(&self, _chat: &ChatKey) -> Vec<&'static str> {
        Vec::new()
    }
    /// Consume one-time session and approval notices for the next chat reply.
    fn take_notice(&self, _chat: &ChatKey) -> Option<String> {
        None
    }
    /// Aggregate live agent text updates until the prompt response arrives.
    fn prompt(&self, chat: ChatKey, text: String) -> BoxFuture<'_, Result<TurnResult>>;
    fn new_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<SessionId>>;
    fn reset_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<SessionReset>> {
        Box::pin(async move {
            Ok(SessionReset {
                session_id: self.new_session(chat).await?,
                memory_failed: false,
            })
        })
    }
    /// False if no turn is in flight for this chat.
    fn cancel(&self, chat: ChatKey) -> BoxFuture<'_, Result<bool>>;
    fn status(&self, chat: &ChatKey) -> WorkerStatus;
}

pub trait WorkerPool: Send + Sync {
    fn worker(&self, agent: &str) -> Option<Arc<dyn ResidentWorker>>;
    fn shutdown(&self) -> BoxFuture<'_, Result<()>>;
}

/// Start one resident supervisor per agent. Children are spawned
/// immediately, before any message arrives.
pub async fn start(
    agents: &[AgentConfig],
    state: Arc<dyn StateStore>,
) -> Result<Arc<dyn WorkerPool>> {
    start_with_channels(agents, &Channels::default(), state).await
}

/// Scrub custom channel credential names as well as the defaults.
pub async fn start_with_channels(
    agents: &[AgentConfig],
    channels: &Channels,
    state: Arc<dyn StateStore>,
) -> Result<Arc<dyn WorkerPool>> {
    anyhow::ensure!(
        !agents.iter().any(|a| a.tools),
        "use start_configured for agents with tools"
    );
    worker::start_pool(agents, channels.secret_env_names(), state, None).await
}

/// Start workers with a private MCP relay if requested. A caller requiring
/// all configured tools can rely on startup failing if the socket cannot bind.
/// The executable is resolved by the caller once at startup.
pub async fn start_configured(
    config: &crate::config::Config,
    state: Arc<dyn StateStore>,
    executable: std::path::PathBuf,
) -> Result<Arc<dyn WorkerPool>> {
    configured_pool(config, state, executable, true).await
}

/// Keep chat available when only the optional local relay fails. Do not
/// advertise tools, substitute another socket, or remove a non-socket.
pub async fn start_daemon(
    config: &crate::config::Config,
    state: Arc<dyn StateStore>,
    executable: std::path::PathBuf,
) -> Result<Arc<dyn WorkerPool>> {
    configured_pool(config, state, executable, false).await
}

async fn configured_pool(
    config: &crate::config::Config,
    state: Arc<dyn StateStore>,
    executable: std::path::PathBuf,
    require_tools: bool,
) -> Result<Arc<dyn WorkerPool>> {
    let server = if config.agents.iter().any(|a| a.tools) {
        match crate::mcp::Server::start(&config.state_dir, executable) {
            Ok(server) => Some(server),
            Err(error) if require_tools => return Err(error),
            Err(error) => {
                eprintln!("warning: MCP tools disabled, check mcp.sock and restart. {error}");
                None
            }
        }
    } else {
        None
    };
    worker::start_pool(
        &config.agents,
        config.channels.secret_env_names(),
        state,
        server,
    )
    .await
}
