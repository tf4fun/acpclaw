use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::state::WeixinCredentials;
use crate::types::{ChannelKind, ChatKey, ChatType};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_attachment_wait")]
    pub attachment_wait_secs: u32,
    pub timezone: Option<String>,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default = "default_state_dir")]
    pub state_dir: PathBuf,
    pub default_agent: Option<String>,
    pub agents: Vec<AgentConfig>,
    #[serde(default)]
    pub schedules: Vec<ScheduleConfig>,
    #[serde(default)]
    pub channels: Channels,
}

fn default_attachment_wait() -> u32 {
    5
}

fn default_log_level() -> String {
    "info".into()
}

fn default_state_dir() -> PathBuf {
    "~/.local/state/acpclaw".into()
}

impl Config {
    pub(crate) fn agent(&self, name: &str) -> Option<&AgentConfig> {
        self.agents.iter().find(|a| a.name == name)
    }

    pub(crate) fn reminder_zone(&self) -> &str {
        self.timezone.as_deref().unwrap_or("Asia/Shanghai")
    }

    /// Parse and resolve paths relative to the configuration file.
    ///
    /// `~/` in `state_dir` and in each agent `home_dir` is expanded, relative
    /// paths are resolved against the directory containing the configuration
    /// file, and existing paths are canonicalized. Loading only parses the
    /// file: existence of workspaces and executables, routing references and
    /// credentials are checked by [`Config::validate`]. This separation lets
    /// `weixin-login` bootstrap credentials before any agent is valid.
    pub fn load(path: &Path) -> Result<Self> {
        let content = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file `{}`", path.display()))?;
        let mut config: Config = toml::from_str(&content)
            .map_err(|mut e: toml::de::Error| {
                // Keep the field path, not the source line (possibly a secret).
                e.set_input(None);
                e
            })
            .with_context(|| format!("failed to parse config file `{}`", path.display()))?;
        if config.state_dir.as_os_str().is_empty() {
            bail!("state_dir: must not be empty");
        }
        config.state_dir = resolve_config_path(path, &config.state_dir)?;
        for agent in &mut config.agents {
            agent.home_dir = resolve_config_path(path, &agent.home_dir)?;
        }
        Ok(config)
    }

    /// Check agent paths, executable lookup, routes and channel settings.
    ///
    /// Errors are field-specific (for example `agents[0].command` or
    /// `channels.qqbot.client_secret_env`) and never contain secret values.
    /// Secrets from the environment are only resolved for enabled channels.
    /// For an enabled Weixin channel without an explicit token, the saved
    /// login under `state_dir` is consulted read-only: `check` never writes
    /// state.
    pub fn validate(&self) -> Result<()> {
        let needs_login = self.validate_settings()?;
        self.saved_login(needs_login).map(|_| ())
    }

    /// Resolve the saved account and its access policy together, once per
    /// startup. The channel and router must use the same login even if the
    /// credentials file is replaced while the daemon is starting.
    /// Returns true if access was restricted to the scanner.
    pub fn prepare(&mut self) -> Result<bool> {
        let needs_login = self.validate_settings()?;
        self.apply_login(needs_login)
    }

    /// An unavailable saved login need not disable a healthy QQ channel.
    /// Keep Weixin marked as configured for single-owner privilege checks.
    /// None means the daemon must not start the Weixin channel.
    pub fn prepare_for_run(&mut self) -> Result<Option<bool>> {
        let needs_login = self.validate_settings()?;
        match self.apply_login(needs_login) {
            Err(error) if self.channels.qqbot.enabled => {
                eprintln!(
                    "warning: Weixin disabled, check weixin-credentials.json and run weixin-login before restarting. {error}"
                );
                Ok(None)
            }
            result => result.map(Some),
        }
    }

    fn saved_login(&self, needs_login: bool) -> Result<Option<WeixinCredentials>> {
        let wx = &self.channels.weixin;
        if needs_login {
            let saved = validate_saved_weixin_credentials(self, wx.account_id.as_deref())?;
            if wx.allow_from.is_none() && saved.ilink_user_id == "*" {
                bail!("channels.weixin: invalid saved user ID, run weixin-login again");
            }
            reqwest::header::HeaderValue::from_str(&saved.bot_token)
                .context("channels.weixin: invalid saved token, run weixin-login again")?;
            Ok(Some(saved))
        } else {
            Ok(None)
        }
    }

    fn apply_login(&mut self, needs_login: bool) -> Result<bool> {
        let Some(saved) = self.saved_login(needs_login)? else {
            return Ok(false);
        };
        let wx = &mut self.channels.weixin;
        wx.token = Some(saved.bot_token);
        wx.account_id = Some(saved.account_id);
        if let Some(url) = saved.base_url {
            wx.base_url = url;
        }
        if wx.allow_from.is_none() && !saved.ilink_user_id.trim().is_empty() {
            wx.allow_from = Some(vec![saved.ilink_user_id]);
            return Ok(true);
        }
        Ok(false)
    }

    fn validate_settings(&self) -> Result<bool> {
        let level = self.log_level.trim().to_ascii_lowercase();
        if !matches!(
            level.as_str(),
            "error" | "warn" | "info" | "debug" | "trace" | "off"
        ) {
            bail!(
                "log_level: invalid level `{}` (expected error, warn, info, debug, trace or off)",
                self.log_level
            );
        }
        if self.state_dir.as_os_str().is_empty() {
            bail!("state_dir: must not be empty");
        }
        if self.agents.is_empty() {
            bail!("agents: at least one [[agents]] entry is required");
        }

        let mut names: HashSet<String> = HashSet::new();
        let mut canonical_homes: HashMap<PathBuf, String> = HashMap::new();
        // (channel, "chat_id" | "peer_id", selector value)
        let mut route_selectors: HashSet<(ChannelKind, &'static str, String)> = HashSet::new();

        for (index, agent) in self.agents.iter().enumerate() {
            if agent.name.trim().is_empty() {
                bail!("agents[{index}].name: must not be blank");
            }
            if !names.insert(agent.name.clone()) {
                bail!(
                    "agents[{index}].name: duplicate agent name `{}`",
                    agent.name
                );
            }

            let metadata = fs::metadata(&agent.home_dir).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    anyhow::anyhow!(
                        "agents[{index}].home_dir: directory does not exist: `{}`",
                        agent.home_dir.display()
                    )
                } else {
                    anyhow::anyhow!(
                        "agents[{index}].home_dir: cannot access `{}`: {e}",
                        agent.home_dir.display()
                    )
                }
            })?;
            if !metadata.is_dir() {
                bail!(
                    "agents[{index}].home_dir: not a directory: `{}`",
                    agent.home_dir.display()
                );
            }
            let canonical_home = fs::canonicalize(&agent.home_dir).with_context(|| {
                format!(
                    "agents[{index}].home_dir: cannot canonicalize `{}`",
                    agent.home_dir.display()
                )
            })?;
            if let Some(previous) =
                canonical_homes.insert(canonical_home.clone(), agent.name.clone())
            {
                bail!(
                    "agents[{index}].home_dir: workspace `{}` is also used by agent `{previous}`; agent home_dir values must be distinct",
                    agent.home_dir.display()
                );
            }

            if agent.command.is_empty() {
                bail!("agents[{index}].command: must contain at least the executable");
            }
            if agent.command[0].trim().is_empty() {
                bail!("agents[{index}].command: executable must not be blank");
            }
            if agent.command.iter().any(|arg| arg.contains('\0')) {
                bail!("agents[{index}].command: arguments must not contain NUL bytes");
            }
            for (key, value) in &agent.env {
                if key.trim().is_empty() || key.contains('=') || key.contains('\0') {
                    bail!("agents[{index}].env: invalid variable name `{key}`");
                }
                if value.contains('\0') {
                    bail!("agents[{index}].env.{key}: value must not contain NUL bytes");
                }
            }
            if agent
                .model
                .as_deref()
                .is_some_and(|model| model.trim().is_empty())
            {
                bail!("agents[{index}].model: must not be blank");
            }

            for (route_index, route) in agent.routes.iter().enumerate() {
                let field = format!("agents[{index}].routes[{route_index}]");
                let (selector_kind, selector) = match (&route.chat_id, &route.peer_id) {
                    (Some(_), Some(_)) => {
                        bail!("{field}: exactly one of chat_id or peer_id must be set, not both")
                    }
                    (None, None) => {
                        bail!("{field}: exactly one of chat_id or peer_id must be set")
                    }
                    (Some(value), None) => ("chat_id", value),
                    (None, Some(value)) => ("peer_id", value),
                };
                if selector.trim().is_empty() {
                    bail!("{field}.{selector_kind}: must not be blank");
                }
                let key = (route.channel, selector_kind, selector.clone());
                if !route_selectors.insert(key) {
                    bail!(
                        "{field}: ambiguous route for channel `{}` {selector_kind} `{selector}`; another agent already claims this selector",
                        channel_name(route.channel)
                    );
                }
            }

            validate_executable(agent, index, &canonical_home)?;
        }

        check_agent_ref(self.default_agent.as_deref(), "default_agent", &names)?;
        if let Some(zone) = &self.timezone {
            crate::scheduler::zone(zone).context("timezone: expected an IANA zone name")?;
        }
        if self.agents.iter().any(|a| a.tools) {
            crate::mcp::path(&self.state_dir)?;
        }
        let mut jobs = HashSet::new();
        for (i, job) in self.schedules.iter().enumerate() {
            if job.name.trim().is_empty() || !jobs.insert(job.name.trim()) {
                bail!("schedules[{i}].name: must be unique and non-blank");
            }
            check_agent_ref(Some(&job.agent), &format!("schedules[{i}].agent"), &names)?;
            if !(60..=86400).contains(&job.timeout_secs) {
                bail!("schedules[{i}].timeout_secs: expected 60..=86400");
            }
            if job.prompt.trim().is_empty() {
                bail!("schedules[{i}].prompt: must not be blank");
            }
            if job.deliver.chat_id.trim().is_empty() {
                bail!("schedules[{i}].deliver.chat_id: must not be blank");
            }
            if job
                .gate_command
                .first()
                .is_some_and(|s| s.trim().is_empty())
                || job.gate_command.iter().any(|s| s.contains('\0'))
            {
                bail!("schedules[{i}].gate_command: invalid command");
            }
            if let Some(zone) = &job.timezone {
                crate::scheduler::zone(zone).with_context(|| {
                    format!("schedules[{i}].timezone: expected an IANA zone name")
                })?;
            }
            if job
                .catch_up_secs
                .is_some_and(|secs| secs > 86400 || job.cron.is_none())
            {
                bail!("schedules[{i}].catch_up_secs: only valid for cron, maximum 86400");
            }
            let agent = self.agent(&job.agent).unwrap();
            if let Some(mode) = job.permission_mode
                && !agent.permission_mode.permits(mode)
            {
                bail!("schedules[{i}].permission_mode: cannot relax the agent's permission mode");
            }
            crate::scheduler::Timing::parse(job)
                .with_context(|| format!("schedules[{i}]: invalid every_secs or cron"))?;
        }

        // --- Weixin channel -------------------------------------------------
        let weixin = &self.channels.weixin;
        weixin.validate_base_url()?;
        validate_secret_pair(
            &weixin.token,
            &weixin.token_env,
            "channels.weixin.token",
            "channels.weixin.token_env",
        )?;
        if weixin
            .account_id
            .as_deref()
            .is_some_and(|account_id| account_id.trim().is_empty())
        {
            bail!("channels.weixin.account_id: must not be blank");
        }
        check_allow_from(weixin.allow_from.as_ref(), "channels.weixin.allow_from")?;
        check_agent_ref(
            weixin.default_agent.as_deref(),
            "channels.weixin.default_agent",
            &names,
        )?;
        let needs_login = weixin.enabled && weixin.resolved_token()?.is_none();

        // --- QQBot channel --------------------------------------------------
        let qqbot = &self.channels.qqbot;
        validate_secret_pair(
            &qqbot.app_id,
            &qqbot.app_id_env,
            "channels.qqbot.app_id",
            "channels.qqbot.app_id_env",
        )?;
        validate_secret_pair(
            &qqbot.client_secret,
            &qqbot.client_secret_env,
            "channels.qqbot.client_secret",
            "channels.qqbot.client_secret_env",
        )?;
        check_allow_from(qqbot.allow_from.as_ref(), "channels.qqbot.allow_from")?;
        check_agent_ref(
            qqbot.default_agent.as_deref(),
            "channels.qqbot.default_agent",
            &names,
        )?;
        if qqbot.enabled {
            if qqbot.resolved_app_id()?.is_none() {
                bail!(
                    "channels.qqbot.app_id: required when the qqbot channel is enabled (set app_id or app_id_env)"
                );
            }
            if qqbot.resolved_client_secret()?.is_none() {
                bail!(
                    "channels.qqbot.client_secret: required when the qqbot channel is enabled (set client_secret or client_secret_env)"
                );
            }
        }

        Ok(needs_login)
    }
}

fn channel_name(kind: ChannelKind) -> &'static str {
    match kind {
        ChannelKind::Weixin => "weixin",
        ChannelKind::Qqbot => "qqbot",
    }
}

fn check_agent_ref(value: Option<&str>, field: &str, names: &HashSet<String>) -> Result<()> {
    if let Some(name) = value {
        if name.trim().is_empty() {
            bail!("{field}: must not be blank");
        }
        if !names.contains(name) {
            bail!("{field}: unknown agent `{name}`");
        }
    }
    Ok(())
}

/// Apply the effective sender list before caching peer data, then check
/// again in the router for every channel, including custom implementations.
pub(crate) fn admits(allow_from: Option<&[String]>, peer_id: &str) -> bool {
    allow_from.is_none_or(|ids| ids.iter().any(|id| id == "*" || id == peer_id))
}

fn check_allow_from(allow_from: Option<&Vec<String>>, field: &str) -> Result<()> {
    if let Some(entries) = allow_from {
        if entries.len() > 1 && entries.iter().any(|entry| entry == "*") {
            bail!("{field}: wildcard * must be the only entry");
        }
        for (index, entry) in entries.iter().enumerate() {
            if entry.trim().is_empty() {
                bail!("{field}[{index}]: peer id must not be blank");
            }
        }
        // An empty list is meaningful: it denies every peer.
    }
    Ok(())
}

/// Validate a literal/environment secret pair shape without resolving it.
fn validate_secret_pair(
    literal: &Option<String>,
    env_name: &Option<String>,
    literal_field: &str,
    env_field: &str,
) -> Result<()> {
    match (literal, env_name) {
        (Some(_), Some(_)) => {
            bail!("{literal_field} and {env_field}: mutually exclusive; set only one of them")
        }
        (Some(value), None) => {
            if value.trim().is_empty() {
                bail!("{literal_field}: must not be blank");
            }
        }
        (None, Some(name)) => {
            if name.trim().is_empty() {
                bail!("{env_field}: environment variable name must not be blank");
            }
        }
        (None, None) => {}
    }
    Ok(())
}

/// Resolve a literal/environment secret pair.
///
/// The environment is only consulted when an env var name is configured.
/// Errors name the field and the environment variable, never any value.
fn resolve_secret(
    literal: &Option<String>,
    env_name: &Option<String>,
    literal_field: &str,
    env_field: &str,
) -> Result<Option<String>> {
    validate_secret_pair(literal, env_name, literal_field, env_field)?;
    match (literal, env_name) {
        (Some(value), None) => Ok(Some(value.clone())),
        (None, Some(name)) => match env::var(name) {
            Ok(value) => {
                if value.trim().is_empty() {
                    bail!("{env_field}: environment variable `{name}` is empty");
                }
                Ok(Some(value))
            }
            Err(env::VarError::NotPresent) => {
                bail!("{env_field}: environment variable `{name}` is not set")
            }
            Err(env::VarError::NotUnicode(_)) => {
                bail!("{env_field}: environment variable `{name}` is not valid Unicode")
            }
        },
        (None, None) => Ok(None),
        (Some(_), Some(_)) => unreachable!("rejected by validate_secret_pair"),
    }
}

pub(crate) fn validate_http_url(value: &str, field: &str) -> Result<()> {
    let url = reqwest::Url::parse(value)
        .map_err(|e| anyhow::anyhow!("{field}: invalid URL `{value}`: {e}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        bail!("{field}: URL scheme must be http or https, got `{value}`");
    }
    if url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        bail!("{field}: base URL cannot contain credentials, query or fragment");
    }
    match url.host_str() {
        Some(host) if !host.is_empty() => Ok(()),
        _ => bail!("{field}: URL must contain a host, got `{value}`"),
    }
}

/// When an enabled Weixin channel has no explicit token, `check` requires a
/// usable saved login. This only reads state; it never writes it.
fn validate_saved_weixin_credentials(
    config: &Config,
    account_selector: Option<&str>,
) -> Result<WeixinCredentials> {
    let path = expand_tilde(&config.state_dir)?.join("weixin-credentials.json");
    let content = crate::state::read_state_file(&path)
        .with_context(||format!("channels.weixin.token: cannot read saved credentials at `{}`",path.display()))?
        .with_context(||format!(
            "channels.weixin.token: no token or token_env configured and no saved credentials found at `{}` (run `acpclaw weixin-login` or set a token)",
            path.display()
        ))?;
    let saved: WeixinCredentials = serde_json::from_str(&content).map_err(|_| {
        anyhow::anyhow!(
            "channels.weixin: saved credentials at `{}` are malformed",
            path.display()
        )
    })?;
    if saved.bot_token.trim().is_empty() || saved.account_id.trim().is_empty() {
        bail!(
            "channels.weixin: saved credentials at `{}` are incomplete",
            path.display()
        );
    }
    if let Some(url) = &saved.base_url {
        validate_http_url(url, "channels.weixin: saved base_url")?;
    }
    if account_selector.is_some_and(|selector| selector != saved.account_id) {
        bail!("channels.weixin.account_id: selector does not match the saved credentials account");
    }
    Ok(saved)
}

fn validate_executable(agent: &AgentConfig, index: usize, canonical_home: &Path) -> Result<()> {
    let field = format!("agents[{index}].command");
    let program = &agent.command[0];
    if program.contains('/') {
        return check_executable_file(&canonical_home.join(program), &field, program);
    }

    // Bare program name: search the effective PATH (the agent's own `env`
    // overrides win over the daemon environment). Relative PATH entries are
    // resolved against the child's working directory, as the OS would.
    let path_var: OsString = match agent.env.get("PATH") {
        Some(value) => OsString::from(value),
        None => env::var_os("PATH").ok_or_else(|| {
            anyhow::anyhow!(
                "{field}: cannot look up executable `{program}` for agent `{}` because PATH is not set",
                agent.name
            )
        })?,
    };
    for dir in env::split_paths(&path_var) {
        if is_executable_file(&canonical_home.join(dir).join(program)) {
            return Ok(());
        }
    }
    bail!(
        "{field}: executable `{program}` not found in the effective PATH for agent `{}`",
        agent.name
    )
}

fn check_executable_file(path: &Path, field: &str, program: &str) -> Result<()> {
    let metadata = fs::metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            anyhow::anyhow!(
                "{field}: executable `{program}` not found at `{}`",
                path.display()
            )
        } else {
            anyhow::anyhow!(
                "{field}: cannot access executable `{program}` at `{}`: {e}",
                path.display()
            )
        }
    })?;
    if !metadata.is_file() {
        bail!(
            "{field}: executable `{program}` at `{}` is not a regular file",
            path.display()
        );
    }
    if metadata.permissions().mode() & 0o111 == 0 {
        bail!(
            "{field}: executable `{program}` at `{}` is not executable",
            path.display()
        );
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn expand_tilde(path: &Path) -> Result<PathBuf> {
    expand_tilde_with(path, home_dir().as_deref())
}

fn expand_tilde_with(path: &Path, home: Option<&Path>) -> Result<PathBuf> {
    let Some(text) = path.to_str() else {
        return Ok(path.to_path_buf());
    };
    let rest = if text == "~" {
        Some("")
    } else {
        text.strip_prefix("~/")
    };
    match rest {
        None => Ok(path.to_path_buf()),
        Some(rest) => match home {
            Some(home) => Ok(if rest.is_empty() {
                home.to_path_buf()
            } else {
                home.join(rest)
            }),
            None => {
                bail!(
                    "cannot expand `~` in path `{}`: HOME is not set",
                    path.display()
                )
            }
        },
    }
}

fn resolve_config_path(config_path: &Path, raw: &Path) -> Result<PathBuf> {
    if raw.as_os_str().is_empty() {
        return Ok(PathBuf::new());
    }
    let parent = config_path.parent().context("missing config file name")?;
    let expanded = parent.join(expand_tilde(raw)?);
    let resolved = if expanded.is_absolute() {
        expanded
    } else {
        env::current_dir()
            .context("cannot determine the current directory")?
            .join(expanded)
    };
    Ok(fs::canonicalize(&resolved).unwrap_or(resolved))
}

pub(crate) const fn default_schedule_timeout() -> u64 {
    3600
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    #[serde(default = "default_schedule_timeout")]
    pub timeout_secs: u64,
    pub timezone: Option<String>,
    pub catch_up_secs: Option<u64>,
    pub permission_mode: Option<PermissionMode>,
    pub name: String,
    pub agent: String,
    pub every_secs: Option<u64>,
    pub cron: Option<String>,
    pub prompt: String,
    pub deliver: DeliverTarget,
    #[serde(default)]
    pub gate_command: Vec<String>,
}

pub type DeliverTarget = ChatKey;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum SessionScope {
    #[default]
    PerChat,
    Shared,
}

impl SessionScope {
    pub(crate) fn key(self, chat: ChatKey) -> ChatKey {
        match self {
            Self::PerChat => chat,
            // Reserved internal key: Weixin only receives DMs, and delivery
            // targets require nonempty IDs. Never use it as a destination.
            Self::Shared => ChatKey {
                channel: ChannelKind::Weixin,
                chat_type: ChatType::Group,
                chat_id: String::new(),
            },
        }
    }
}

/// How much of a turn's text reaches the chat. Transcripts keep all of it.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ReplyMode {
    #[default]
    Final,
    All,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    #[serde(default)]
    pub reply_mode: ReplyMode,
    #[serde(default)]
    pub tools: bool,
    #[serde(default)]
    pub save_memory_on_new: bool,
    #[serde(default)]
    pub inbox_retention_days: u32,
    #[serde(default)]
    pub session_scope: SessionScope,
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

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    #[default]
    AutoApprove,
    DenyAll,
    Ask,
}

impl PermissionMode {
    pub(crate) fn permits(self, requested: Self) -> bool {
        self == Self::AutoApprove || self == requested || requested == Self::DenyAll
    }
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

impl Channels {
    pub(crate) fn allow_from(&self, kind: ChannelKind) -> Option<&[String]> {
        match kind {
            ChannelKind::Weixin => self.weixin.allow_from.as_deref(),
            ChannelKind::Qqbot => self.qqbot.allow_from.as_deref(),
        }
    }

    pub(crate) fn secret_env_names(&self) -> Vec<String> {
        [
            Some("WEIXIN_TOKEN"),
            Some("QQ_APP_ID"),
            Some("QQ_CLIENT_SECRET"),
            self.weixin.token_env.as_deref(),
            self.qqbot.app_id_env.as_deref(),
            self.qqbot.client_secret_env.as_deref(),
        ]
        .into_iter()
        .flatten()
        .map(str::to_owned)
        .collect()
    }
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum WeixinMarkdownMode {
    #[default]
    Strip,
    Raw,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum QqbotMarkdownMode {
    #[default]
    Strip,
    Native,
    Raw,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WeixinConfig {
    pub markdown_mode: WeixinMarkdownMode,
    pub tool_progress: bool,
    pub enabled: bool,
    pub base_url: String,
    pub cdn_base_url: String,
    pub token: Option<String>,
    pub token_env: Option<String>,
    pub account_id: Option<String>,
    pub allow_from: Option<Vec<String>>,
    pub default_agent: Option<String>,
}

impl Default for WeixinConfig {
    fn default() -> Self {
        Self {
            markdown_mode: WeixinMarkdownMode::default(),
            tool_progress: false,
            enabled: false,
            base_url: "https://ilinkai.weixin.qq.com".into(),
            cdn_base_url: "https://novac2c.cdn.weixin.qq.com/c2c".into(),
            token: None,
            token_env: None,
            account_id: None,
            allow_from: None,
            default_agent: None,
        }
    }
}

impl WeixinConfig {
    /// Validate only the base URL. This is all `weixin-login` needs besides
    /// a writable state directory, so login can bootstrap a disabled
    /// channel without valid agents or other credentials.
    pub fn validate_base_url(&self) -> Result<()> {
        validate_http_url(&self.base_url, "channels.weixin.base_url")?;
        validate_http_url(&self.cdn_base_url, "channels.weixin.cdn_base_url")
    }

    /// Resolve the configured token (literal or via `token_env`), if any.
    /// Returns `None` when neither is configured, meaning the saved login
    /// should be used. Shared with the M3 channel implementation.
    pub fn resolved_token(&self) -> Result<Option<String>> {
        let token = resolve_secret(
            &self.token,
            &self.token_env,
            "channels.weixin.token",
            "channels.weixin.token_env",
        )?;
        if let Some(value) = &token {
            if self
                .account_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
            {
                bail!("channels.weixin.account_id: required with an explicit token");
            }
            reqwest::header::HeaderValue::from_str(value)
                .context("channels.weixin.token: invalid header value")?;
        }
        Ok(token)
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QqbotConfig {
    pub markdown_mode: QqbotMarkdownMode,
    pub enabled: bool,
    pub app_id: Option<String>,
    pub app_id_env: Option<String>,
    pub client_secret: Option<String>,
    pub client_secret_env: Option<String>,
    pub allow_from: Option<Vec<String>>,
    pub default_agent: Option<String>,
}

impl QqbotConfig {
    /// Resolve the configured app id (literal or via `app_id_env`), if any.
    /// Shared with the M3 channel implementation.
    pub fn resolved_app_id(&self) -> Result<Option<String>> {
        resolve_secret(
            &self.app_id,
            &self.app_id_env,
            "channels.qqbot.app_id",
            "channels.qqbot.app_id_env",
        )
    }

    /// Resolve the configured client secret (literal or via
    /// `client_secret_env`), if any. Shared with the M3 channel
    /// implementation.
    pub fn resolved_client_secret(&self) -> Result<Option<String>> {
        resolve_secret(
            &self.client_secret,
            &self.client_secret_env,
            "channels.qqbot.client_secret",
            "channels.qqbot.client_secret_env",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn markdown_modes_are_channel_specific() {
        let defaults: Channels = toml::from_str("").unwrap();
        assert!(defaults.qqbot.markdown_mode == QqbotMarkdownMode::Strip);
        assert!(defaults.weixin.markdown_mode == WeixinMarkdownMode::Strip);
        let modes: Channels =
            toml::from_str("qqbot.markdown_mode = 'native'\nweixin.markdown_mode = 'raw'").unwrap();
        assert!(modes.qqbot.markdown_mode == QqbotMarkdownMode::Native);
        assert!(modes.weixin.markdown_mode == WeixinMarkdownMode::Raw);
        assert!(toml::from_str::<Channels>("weixin.markdown_mode = 'native'").is_err());
        assert!(toml::from_str::<Channels>("qqbot.markdown_mode = 'invalid'").is_err());
    }

    fn set_env(name: &str, value: Option<&str>) {
        // SAFETY: tests that mutate the environment hold ENV_LOCK, and the
        // variable names used here are unique to these tests.
        unsafe {
            match value {
                Some(value) => env::set_var(name, value),
                None => env::remove_var(name),
            }
        }
    }

    fn write_executable(path: &Path, executable: bool) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, "#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = if executable { 0o755 } else { 0o644 };
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }
    }

    /// A Config that passes validation, rooted in `dir`.
    fn valid_config(dir: &Path) -> Config {
        let home = dir.join("home");
        fs::create_dir_all(&home).unwrap();
        let bin = dir.join("bin");
        let executable = bin.join("agent-bin");
        write_executable(&executable, true);
        Config {
            attachment_wait_secs: default_attachment_wait(),
            timezone: None,
            log_level: "info".into(),
            state_dir: dir.join("state"),
            default_agent: Some("personal".into()),
            agents: vec![AgentConfig {
                reply_mode: Default::default(),
                tools: false,
                save_memory_on_new: false,
                inbox_retention_days: 0,
                name: "personal".into(),
                home_dir: home,
                command: vec![executable.to_string_lossy().into_owned()],
                env: BTreeMap::new(),
                model: None,
                session_scope: Default::default(),
                permission_mode: PermissionMode::AutoApprove,
                routes: Vec::new(),
            }],
            schedules: vec![],
            channels: Channels::default(),
        }
    }

    fn write_saved_credentials(config: &Config, account_id: &str) {
        fs::create_dir_all(&config.state_dir).unwrap();
        let body = format!(
            "{{\"bot_token\":\"saved-token\",\"account_id\":\"{account_id}\",\"ilink_user_id\":\"user-1\",\"base_url\":null}}"
        );
        fs::write(config.state_dir.join("weixin-credentials.json"), body).unwrap();
    }

    fn write_config(dir: &Path, body: &str) -> PathBuf {
        fs::create_dir_all(dir).unwrap();
        let path = dir.join("acpclaw.toml");
        fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn permission_ask_is_opt_in() {
        let agent: AgentConfig =
            toml::from_str("name='a'\nhome_dir='.'\ncommand=['true']\npermission_mode='ask'")
                .unwrap();
        assert_eq!(agent.permission_mode, PermissionMode::Ask);
        assert_eq!(PermissionMode::default(), PermissionMode::AutoApprove);
    }

    #[test]
    fn example_file_parses_with_defaults() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("acpclaw.example.toml");
        let config = Config::load(&path).unwrap();
        assert_eq!(config.log_level, "info");
        assert_eq!(config.default_agent.as_deref(), Some("personal"));
        assert_eq!(config.agents.len(), 1);
        let agent = &config.agents[0];
        assert_eq!(agent.name, "personal");
        assert_eq!(agent.command, vec!["opencode".to_string(), "acp".into()]);
        assert_eq!(agent.permission_mode, PermissionMode::AutoApprove);
        assert_eq!(agent.routes.len(), 1);
        assert_eq!(agent.routes[0].channel, ChannelKind::Qqbot);
        assert_eq!(agent.routes[0].chat_id.as_deref(), Some("group-openid"));
        assert!(!config.channels.weixin.enabled);
        assert_eq!(
            config.channels.weixin.base_url,
            "https://ilinkai.weixin.qq.com"
        );
        assert_eq!(
            config
                .channels
                .weixin
                .allow_from
                .as_ref()
                .map(|entries| entries.join(",")),
            Some("peer@im.wechat".to_string())
        );
        assert!(!config.channels.qqbot.enabled);
        assert_eq!(
            config.channels.qqbot.app_id_env.as_deref(),
            Some("QQ_APP_ID")
        );
    }

    #[test]
    fn load_applies_omitted_defaults() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("home")).unwrap();
        let body = "[[agents]]\nname = \"a\"\nhome_dir = \"home\"\ncommand = [\"true\"]\n";
        let path = write_config(dir.path(), body);
        let config = Config::load(&path).unwrap();
        assert_eq!(config.log_level, "info");
        // Default state dir is expanded from `~/`.
        assert_eq!(config.agents[0].session_scope, SessionScope::PerChat);
        assert!(config.schedules.is_empty());
        let shared: Config = toml::from_str(&format!("{body}session_scope = 'shared'")).unwrap();
        assert_eq!(shared.agents[0].session_scope, SessionScope::Shared);
        assert!(toml::from_str::<Config>(&format!("{body}session_scope = 'unknown'")).is_err());
        assert!(config.state_dir.is_absolute(), "{:?}", config.state_dir);
        assert!(config.state_dir.ends_with(".local/state/acpclaw"));
        assert_eq!(
            config.agents[0].permission_mode,
            PermissionMode::AutoApprove
        );
        assert!(config.agents[0].env.is_empty());
        assert!(config.agents[0].routes.is_empty());
        assert!(!config.channels.weixin.enabled);
        assert!(!config.channels.qqbot.enabled);
        assert_eq!(
            config.channels.weixin.base_url,
            "https://ilinkai.weixin.qq.com"
        );
    }

    #[test]
    fn load_resolves_relative_paths_against_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir_all(sub.join("home")).unwrap();
        fs::create_dir_all(sub.join("state")).unwrap();
        let body = "state_dir = \"state\"\n[[agents]]\nname = \"a\"\nhome_dir = \"home\"\ncommand = [\"true\"]\n";
        let path = write_config(&sub, body);
        let config = Config::load(&path).unwrap();
        assert_eq!(
            config.state_dir,
            fs::canonicalize(sub.join("state")).unwrap()
        );
        assert_eq!(
            config.agents[0].home_dir,
            fs::canonicalize(sub.join("home")).unwrap()
        );
    }

    #[test]
    fn expand_tilde_uses_supplied_home() {
        let home = Path::new("/home/tester");
        assert_eq!(
            expand_tilde_with(Path::new("~"), Some(home)).unwrap(),
            PathBuf::from("/home/tester")
        );
        assert_eq!(
            expand_tilde_with(Path::new("~/agents/a"), Some(home)).unwrap(),
            PathBuf::from("/home/tester/agents/a")
        );
        assert_eq!(
            expand_tilde_with(Path::new("/abs/path"), Some(home)).unwrap(),
            PathBuf::from("/abs/path")
        );
        assert!(expand_tilde_with(Path::new("~"), None).is_err());
    }

    #[test]
    fn load_rejects_unknown_fields_and_bad_permission_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(dir.path(), "bogus = 1\nagents = []\n");
        let err = Config::load(&path).err().expect("unknown field must fail");
        assert!(format!("{err:#}").contains("bogus"), "{err:#}");

        let body = "[[agents]]\nname=\"a\"\nhome_dir=\".\"\ncommand=[\"true\"]\npermission_mode=\"yolo\"\n";
        let path = write_config(dir.path(), body);
        let err = Config::load(&path)
            .err()
            .expect("bad permission mode must fail");
        assert!(format!("{err:#}").contains("permission_mode"), "{err:#}");
    }

    #[test]
    fn load_missing_file_is_an_error() {
        let err = Config::load(Path::new("definitely/missing/acpclaw.toml"))
            .err()
            .expect("missing file must fail");
        assert!(format!("{err:#}").contains("failed to read"), "{err:#}");
    }

    #[test]
    fn v04_config_keeps_default_clocks_and_tools_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(
            dir.path(),
            r#"
            default_agent="old"
            [[agents]]
            name="old"
            command=["true"]
            home_dir="."
            [[schedules]]
            name="morning"
            agent="old"
            cron="0 8 * * *"
            prompt="brief"
            deliver={channel="weixin",chat_type="dm",chat_id="me"}
        "#,
        );
        let cfg = Config::load(&path).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.reminder_zone(), "Asia/Shanghai");
        assert_eq!(cfg.log_level, "info");
        assert_eq!(default_state_dir(), PathBuf::from("~/.local/state/acpclaw"));
        assert_eq!(cfg.agents[0].session_scope, SessionScope::PerChat);
        assert_eq!(cfg.agents[0].permission_mode, PermissionMode::AutoApprove);
        assert!(cfg.agents[0].model.is_none());
        assert!(!cfg.channels.weixin.enabled && !cfg.channels.qqbot.enabled);
        assert!(
            cfg.channels.weixin.allow_from.is_none() && cfg.channels.qqbot.allow_from.is_none()
        );
        assert!(cfg.channels.weixin.markdown_mode == WeixinMarkdownMode::Strip);
        assert!(cfg.channels.qqbot.markdown_mode == QqbotMarkdownMode::Strip);
        assert!(cfg.timezone.is_none() && cfg.schedules[0].timezone.is_none());
        assert_eq!(cfg.schedules[0].catch_up_secs, None);
        assert_eq!(cfg.schedules[0].timeout_secs, 3600);
        assert_eq!(cfg.schedules[0].permission_mode, None);
        assert!(!cfg.agents[0].tools);
        assert!(!cfg.agents[0].save_memory_on_new);
        assert_eq!(cfg.agents[0].inbox_retention_days, 0);
        assert_eq!(cfg.agents[0].reply_mode, ReplyMode::Final);
        assert_eq!(cfg.attachment_wait_secs, 5);
    }

    #[test]
    fn schedules_validate_references_fields_and_timing() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = valid_config(dir.path());
        let job: ScheduleConfig = toml::from_str(
            r#"
            name = "morning"
            agent = "personal"
            cron = "0 9 * * mon-fri"
            prompt = "brief"
            deliver = { channel="qqbot", chat_type="dm", chat_id="me" }
        "#,
        )
        .unwrap();
        cfg.schedules = vec![job.clone()];
        cfg.validate().unwrap();
        cfg.schedules.push(job.clone());
        assert!(cfg.validate().is_err());
        for bad in [
            ScheduleConfig {
                name: " ".into(),
                ..job.clone()
            },
            ScheduleConfig {
                agent: "missing".into(),
                ..job.clone()
            },
            ScheduleConfig {
                prompt: " ".into(),
                ..job.clone()
            },
            ScheduleConfig {
                cron: None,
                ..job.clone()
            },
            ScheduleConfig {
                cron: Some("invalid".into()),
                ..job.clone()
            },
            ScheduleConfig {
                every_secs: Some(10),
                ..job.clone()
            },
            ScheduleConfig {
                every_secs: Some(0),
                cron: None,
                ..job.clone()
            },
            ScheduleConfig {
                gate_command: vec!["".into()],
                ..job.clone()
            },
        ] {
            cfg.schedules = vec![bad];
            assert!(cfg.validate().is_err());
        }
    }

    #[test]
    fn valid_config_passes_and_disabled_channels_skip_secret_resolution() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut config = valid_config(dir.path());
        // Disabled QQ channel references env vars that are not set: `check`
        // must not resolve them (the example config relies on this).
        set_env("ACPCAW_TEST_MISSING_APP", None);
        set_env("ACPCAW_TEST_MISSING_SECRET", None);
        config.channels.qqbot.app_id_env = Some("ACPCAW_TEST_MISSING_APP".into());
        config.channels.qqbot.client_secret_env = Some("ACPCAW_TEST_MISSING_SECRET".into());
        config.validate().unwrap();
    }

    #[track_caller]
    fn assert_invalid(config: &Config, expected: &[&str]) {
        let error = format!("{:#}", config.validate().unwrap_err());
        for field in expected {
            assert!(error.contains(field), "missing {field:?} in {error}");
        }
    }

    #[test]
    fn validate_rejects_bad_log_level_empty_agents_and_unknown_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = valid_config(dir.path());
        config.log_level = "bogus".into();
        assert_invalid(&config, &["log_level"]);

        config.log_level = "INFO".into();
        config.validate().unwrap();

        let mut config = valid_config(dir.path());
        config.agents.clear();
        assert_invalid(&config, &["agents"]);

        let mut config = valid_config(dir.path());
        config.default_agent = Some("ghost".into());
        assert_invalid(&config, &["default_agent"]);

        let mut config = valid_config(dir.path());
        config.channels.weixin.default_agent = Some("ghost".into());
        assert_invalid(&config, &["channels.weixin.default_agent"]);
    }

    #[test]
    fn validate_rejects_duplicate_names_and_homes() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = valid_config(dir.path());
        let mut second = config.agents[0].clone();
        second.name = "personal".into();
        config.agents.push(second);
        assert_invalid(&config, &["name"]);

        // Distinct directory for the second agent, but a symlink back to the
        // first workspace must still be rejected via canonicalization.
        let mut config = valid_config(dir.path());
        let second_home = dir.path().join("home2");
        fs::create_dir_all(&second_home).unwrap();
        let mut second = config.agents[0].clone();
        second.name = "other".into();
        second.home_dir = second_home.clone();
        config.agents.push(second.clone());
        config.validate().unwrap();
        #[cfg(unix)]
        {
            let link = dir.path().join("home-link");
            let first_home = config.agents[0].home_dir.clone();
            std::os::unix::fs::symlink(&first_home, &link).unwrap();
            config.agents[1].home_dir = link;
            assert_invalid(&config, &["home_dir"]);
        }
    }

    #[test]
    fn validate_rejects_missing_and_file_home_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = valid_config(dir.path());
        config.agents[0].home_dir = dir.path().join("does-not-exist");
        assert_invalid(&config, &["home_dir"]);

        let file = dir.path().join("afile");
        fs::write(&file, "x").unwrap();
        config.agents[0].home_dir = file;
        assert_invalid(&config, &["not a directory"]);
    }

    #[test]
    fn validate_rejects_invalid_argv_and_missing_or_nonexecutable_binaries() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = valid_config(dir.path());
        config.agents[0].command = Vec::new();
        assert_invalid(&config, &["command"]);

        let mut config = valid_config(dir.path());
        config.agents[0].command = vec!["  ".into()];
        assert_invalid(&config, &["command"]);

        let mut config = valid_config(dir.path());
        config.agents[0].command = vec![dir.path().join("missing-bin").display().to_string()];
        assert_invalid(&config, &["command", "not found"]);

        #[cfg(unix)]
        {
            let mut config = valid_config(dir.path());
            let plain = dir.path().join("plain-bin");
            write_executable(&plain, false);
            config.agents[0].command = vec![plain.display().to_string()];
            assert_invalid(&config, &["not executable"]);
        }
    }

    #[test]
    fn executable_lookup_uses_child_cwd_and_effective_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = valid_config(dir.path());
        let home = config.agents[0].home_dir.clone();

        // Relative executable is resolved against home_dir.
        write_executable(&home.join("local-agent"), true);
        config.agents[0].command = vec!["./local-agent".into()];
        config.validate().unwrap();

        // Each empty PATH entry, even a completely empty PATH, means the child cwd.
        config.agents[0].command = vec!["local-agent".into()];
        for path in ["", ":elsewhere", "elsewhere:", "left::right"] {
            config.agents[0].env.insert("PATH".into(), path.into());
            config.validate().unwrap();
        }
        config.agents[0]
            .env
            .insert("PATH".into(), "elsewhere".into());
        assert_invalid(&config, &["local-agent", "not found"]);

        // Bare name found via the agent's own PATH override.
        let bin = dir.path().join("pathbin");
        write_executable(&bin.join("path-agent"), true);
        config.agents[0].command = vec!["path-agent".into()];
        config.agents[0]
            .env
            .insert("PATH".into(), bin.display().to_string());
        config.validate().unwrap();

        // A relative PATH entry is resolved against home_dir.
        write_executable(&home.join("relbin").join("rel-agent"), true);
        config.agents[0].command = vec!["rel-agent".into()];
        config.agents[0].env.insert("PATH".into(), "relbin".into());
        config.validate().unwrap();

        // The same name is not found when the effective PATH lacks it, even
        // though it exists under home_dir.
        let empty = dir.path().join("emptybin");
        fs::create_dir_all(&empty).unwrap();
        config.agents[0]
            .env
            .insert("PATH".into(), empty.display().to_string());
        assert_invalid(&config, &["command", "not found"]);
    }

    #[test]
    fn validate_rejects_bad_routes_and_ambiguous_selectors() {
        let dir = tempfile::tempdir().unwrap();
        let route = |chat: Option<&str>, peer: Option<&str>| Route {
            channel: ChannelKind::Qqbot,
            chat_id: chat.map(str::to_string),
            peer_id: peer.map(str::to_string),
        };

        let mut config = valid_config(dir.path());
        config.agents[0].routes = vec![route(Some("c"), Some("p"))];
        assert_invalid(&config, &["routes[0]"]);

        let mut config = valid_config(dir.path());
        config.agents[0].routes = vec![route(None, None)];
        assert_invalid(&config, &["routes[0]"]);

        let mut config = valid_config(dir.path());
        config.agents[0].routes = vec![route(Some("  "), None)];
        assert_invalid(&config, &["chat_id"]);

        // Duplicate chat selector claimed by two agents is ambiguous.
        let mut config = valid_config(dir.path());
        let second_home = dir.path().join("home2");
        fs::create_dir_all(&second_home).unwrap();
        let mut second = config.agents[0].clone();
        second.name = "other".into();
        second.home_dir = second_home;
        config.agents[0].routes = vec![route(Some("group-1"), None)];
        second.routes = vec![route(Some("group-1"), None)];
        config.agents.push(second);
        assert_invalid(&config, &["ambiguous"]);

        // The same value used once as chat_id and once as peer_id is not
        // ambiguous: chat matching takes precedence.
        config.agents[1].routes = vec![route(None, Some("group-1"))];
        config.validate().unwrap();
    }

    #[test]
    fn validate_rejects_bad_env_model_and_allow_from() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = valid_config(dir.path());
        config.agents[0].env.insert("BAD=NAME".into(), "x".into());
        assert_invalid(&config, &["env"]);

        let mut config = valid_config(dir.path());
        config.agents[0].model = Some(" ".into());
        assert_invalid(&config, &["model"]);

        let mut config = valid_config(dir.path());
        config.channels.qqbot.allow_from = Some(vec!["ok".into(), " ".into()]);
        assert_invalid(&config, &["allow_from"]);

        // Empty allowlist is valid and means "deny everyone".
        let mut config = valid_config(dir.path());
        config.channels.qqbot.allow_from = Some(Vec::new());
        config.validate().unwrap();
    }

    #[test]
    fn validate_rejects_invalid_weixin_base_url_even_when_disabled() {
        let dir = tempfile::tempdir().unwrap();
        for bad in [
            "not-a-url",
            "ftp://example.com",
            "https://",
            "https://ho st/x",
        ] {
            let mut config = valid_config(dir.path());
            config.channels.weixin.base_url = bad.into();
            let err = config.validate().unwrap_err();
            assert!(format!("{err:#}").contains("base_url"), "{bad}: {err:#}");
        }
        let mut config = valid_config(dir.path());
        config.channels.weixin.base_url = "http://127.0.0.1:8911/base".into();
        config.validate().unwrap();
        // Login bootstrap validates only the URL, independent of agents.
        config.agents.clear();
        config.channels.weixin.validate_base_url().unwrap();
        config.channels.weixin.base_url = "nope".into();
        let err = config.channels.weixin.validate_base_url().unwrap_err();
        assert!(format!("{err:#}").contains("base_url"), "{err:#}");
    }

    #[test]
    fn validate_rejects_invalid_secret_pairs_even_when_disabled() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = valid_config(dir.path());
        config.channels.weixin.token = Some("t".into());
        config.channels.weixin.token_env = Some("SOME_ENV".into());
        assert_invalid(&config, &["token"]);

        let mut config = valid_config(dir.path());
        config.channels.qqbot.app_id = Some("a".into());
        config.channels.qqbot.app_id_env = Some("SOME_ENV".into());
        assert_invalid(&config, &["app_id"]);

        let mut config = valid_config(dir.path());
        config.channels.qqbot.client_secret = Some("s".into());
        config.channels.qqbot.client_secret_env = Some("SOME_ENV".into());
        assert_invalid(&config, &["client_secret"]);

        let mut config = valid_config(dir.path());
        config.channels.qqbot.app_id = Some(" ".into());
        assert_invalid(&config, &["app_id"]);
    }

    #[test]
    fn enabled_qq_requires_resolvable_credentials() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        set_env("ACPCAW_TEST_QQ_APP", None);
        set_env("ACPCAW_TEST_QQ_SECRET", None);

        let mut config = valid_config(dir.path());
        config.channels.qqbot.enabled = true;
        assert_invalid(&config, &["app_id"]);

        config.channels.qqbot.app_id = Some("app-1".into());
        assert_invalid(&config, &["client_secret"]);

        config.channels.qqbot.app_id = None;
        config.channels.qqbot.app_id_env = Some("ACPCAW_TEST_QQ_APP".into());
        config.channels.qqbot.client_secret_env = Some("ACPCAW_TEST_QQ_SECRET".into());
        assert_invalid(&config, &["ACPCAW_TEST_QQ_APP", "app_id_env"]);

        set_env("ACPCAW_TEST_QQ_APP", Some("app-1"));
        set_env("ACPCAW_TEST_QQ_SECRET", Some("secret-1"));
        config.validate().unwrap();
        set_env("ACPCAW_TEST_QQ_APP", None);
        set_env("ACPCAW_TEST_QQ_SECRET", None);

        // Literal credentials also satisfy an enabled channel.
        let mut config = valid_config(dir.path());
        config.channels.qqbot.enabled = true;
        config.channels.qqbot.app_id = Some("app-1".into());
        config.channels.qqbot.client_secret = Some("secret-1".into());
        config.validate().unwrap();
    }

    #[test]
    fn check_and_run_do_not_follow_links_to_replaced_login_files() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = valid_config(dir.path());
        cfg.channels.weixin.enabled = true;
        write_saved_credentials(&cfg, "acct-1");
        let login = cfg.state_dir.join("weixin-credentials.json");
        let old = dir.path().join("backup.json");
        fs::rename(&login, &old).unwrap();
        std::os::unix::fs::symlink(&old, login).unwrap();
        assert!(cfg.validate().is_err());
        assert!(cfg.prepare_for_run().is_err());
    }

    #[test]
    fn enabled_weixin_needs_token_or_saved_login() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        set_env("ACPCAW_TEST_WX_TOKEN", None);

        // No token and no saved login: rejected.
        let mut config = valid_config(dir.path());
        config.channels.weixin.enabled = true;
        assert_invalid(&config, &["weixin"]);

        // Saved login satisfies it when the account selector matches.
        write_saved_credentials(&config, "acct-1");
        config.validate().unwrap();
        config.channels.weixin.account_id = Some("acct-1".into());
        config.validate().unwrap();
        config.channels.weixin.account_id = Some("other".into());
        assert_invalid(&config, &["account_id"]);
        config.channels.weixin.account_id = None;

        // A malformed saved file is reported, not silently ignored.
        fs::write(config.state_dir.join("weixin-credentials.json"), "not json").unwrap();
        assert_invalid(&config, &["malformed"]);

        // An explicit token_env does not need the saved login, but the
        // environment variable must exist.
        let mut config = valid_config(dir.path());
        config.channels.weixin.enabled = true;
        config.channels.weixin.token_env = Some("ACPCAW_TEST_WX_TOKEN".into());
        assert_invalid(&config, &["ACPCAW_TEST_WX_TOKEN"]);
        set_env("ACPCAW_TEST_WX_TOKEN", Some("tok"));
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("account_id")
        );
        config.channels.weixin.account_id = Some("acct-1".into());
        config.validate().unwrap();
        set_env("ACPCAW_TEST_WX_TOKEN", None);
    }

    #[test]
    fn secret_resolution_helpers() {
        let _guard = ENV_LOCK.lock().unwrap();
        set_env("ACPCAW_TEST_RESOLVE", Some("from-env"));

        let literal = Some("from-literal".to_string());
        assert_eq!(
            resolve_secret(&literal, &None, "f", "f_env").unwrap(),
            Some("from-literal".to_string())
        );
        assert_eq!(
            resolve_secret(&None, &Some("ACPCAW_TEST_RESOLVE".into()), "f", "f_env").unwrap(),
            Some("from-env".to_string())
        );
        assert_eq!(resolve_secret(&None, &None, "f", "f_env").unwrap(), None);

        let err = resolve_secret(
            &Some("x".into()),
            &Some("ACPCAW_TEST_RESOLVE".into()),
            "f",
            "f_env",
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("mutually exclusive"), "{err:#}");

        set_env("ACPCAW_TEST_RESOLVE", None);
        let err =
            resolve_secret(&None, &Some("ACPCAW_TEST_RESOLVE".into()), "f", "f_env").unwrap_err();
        assert!(
            format!("{err:#}").contains("ACPCAW_TEST_RESOLVE"),
            "{err:#}"
        );
        // The error must not leak any secret value.
        assert!(!format!("{err:#}").contains("from-env"), "{err:#}");
    }
}
