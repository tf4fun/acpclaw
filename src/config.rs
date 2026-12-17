use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use serde::Deserialize;

use crate::types::ChannelKind;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default = "default_state_dir")]
    pub state_dir: PathBuf,
    pub default_agent: Option<String>,
    pub agents: Vec<AgentConfig>,
    #[serde(default)]
    pub channels: Channels,
}

fn default_log_level() -> String {
    "info".into()
}

fn default_state_dir() -> PathBuf {
    "~/.local/state/acpclaw".into()
}

impl Config {
    /// Parse and resolve paths relative to the configuration file.
    pub fn load(_path: &Path) -> Result<Self> {
        bail!("configuration loading is pending M1")
    }

    /// Check agent paths, executable lookup, routes and channel settings.
    pub fn validate(&self) -> Result<()> {
        bail!("configuration validation is pending M1")
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub name: String,
    pub home_dir: PathBuf,
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub model: Option<String>,
    #[serde(default)]
    pub permission_mode: PermissionMode,
    #[serde(default)]
    pub routes: Vec<Route>,
}

#[derive(Clone, Copy, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    #[default]
    AutoApprove,
    DenyAll,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub channel: ChannelKind,
    pub chat_id: Option<String>,
    pub peer_id: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Channels {
    pub weixin: WeixinConfig,
    pub qqbot: QqbotConfig,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WeixinConfig {
    pub enabled: bool,
    pub base_url: String,
    pub token: Option<String>,
    pub token_env: Option<String>,
    pub account_id: Option<String>,
    pub allow_from: Option<Vec<String>>,
    pub default_agent: Option<String>,
}

impl Default for WeixinConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "https://ilinkai.weixin.qq.com".into(),
            token: None,
            token_env: None,
            account_id: None,
            allow_from: None,
            default_agent: None,
        }
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QqbotConfig {
    pub enabled: bool,
    pub app_id: Option<String>,
    pub app_id_env: Option<String>,
    pub client_secret: Option<String>,
    pub client_secret_env: Option<String>,
    pub allow_from: Option<Vec<String>>,
    pub default_agent: Option<String>,
}
