use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::{BoxFuture, schema::v1::SessionId};
use anyhow::{Result, bail};

use crate::config::AgentConfig;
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

/// Stable handle across child restarts. The router owns per-chat ordering.
pub trait ResidentWorker: Send + Sync {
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

pub async fn start(
    _agents: &[AgentConfig],
    _state: Arc<dyn StateStore>,
) -> Result<Arc<dyn WorkerPool>> {
    bail!("resident workers are pending M2")
}
