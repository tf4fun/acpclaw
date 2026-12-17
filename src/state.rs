use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use agent_client_protocol::schema::v1::SessionId;
use anyhow::{Result, bail};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::types::TurnKey;

#[derive(Clone, Deserialize, Serialize)]
pub struct SessionRecord {
    pub key: TurnKey,
    pub session_id: SessionId,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct WeixinCredentials {
    pub bot_token: String,
    pub account_id: String,
    pub ilink_user_id: String,
    pub base_url: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct WeixinSync {
    pub sync_buf: String,
    pub context_tokens: BTreeMap<String, String>,
}

/// One shared writer per state directory. Successful writes are durable.
pub trait StateStore: Send + Sync {
    fn session(&self, key: &TurnKey) -> Result<Option<SessionId>>;
    fn save_session(&self, record: SessionRecord) -> BoxFuture<'_, Result<()>>;
    fn credentials(&self) -> Result<Option<WeixinCredentials>>;
    fn save_credentials(&self, value: WeixinCredentials) -> BoxFuture<'_, Result<()>>;
    fn sync(&self, account_id: &str) -> Result<WeixinSync>;
    fn save_sync(&self, account_id: String, value: WeixinSync) -> BoxFuture<'_, Result<()>>;
}

pub async fn open(_state_dir: &Path) -> Result<Arc<dyn StateStore>> {
    bail!("JSON state store is pending M1")
}
