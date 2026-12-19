//! Resident ACP workers: one supervised stdio child per configured agent,
//! kept alive across chats and restarted with backoff after a crash.

mod transport;
mod worker;

use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::BoxFuture;
use agent_client_protocol::schema::v1::SessionId;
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
    pub phase: WorkerPhase,
    pub pid: Option<u32>,
    pub uptime: Option<Duration>,
    pub session_id: Option<SessionId>,
    pub prompting: bool,
}

pub enum TurnResult {
    Completed(String),
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct ModelInfo {
    pub current: String,
    pub choices: Vec<String>,
    pub config_id: agent_client_protocol::schema::v1::SessionConfigId,
}

pub type Approval =
    Arc<dyn Fn(&'static str) -> futures::future::BoxFuture<'static, bool> + Send + Sync>;

/// Stable handle across child restarts. The router owns per-session ordering.
pub trait ResidentWorker: Send + Sync {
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
    /// Aggregate live agent text updates until the prompt response arrives.
    fn prompt(&self, chat: ChatKey, text: String) -> BoxFuture<'_, Result<TurnResult>>;
    fn new_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<SessionId>>;
    /// False if no prompt was in flight for this chat.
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
    worker::start_pool(agents, channels.secret_env_names(), state).await
}
