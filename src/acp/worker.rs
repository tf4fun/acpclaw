//! Resident worker supervisors: one supervisor task per configured agent.
//!
//! Each supervisor owns one child-process generation at a time, drives the
//! ACP connection for it, publishes the connection for prompt callers, and
//! restarts the child with capped exponential backoff after an unexpected
//! exit. Sessions are established lazily per chat key on first use of a
//! generation (`session/load` of the persisted id when supported, falling
//! back to `session/new`), so queued jobs simply wait for readiness.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, Implementation, InitializeRequest, LoadSessionRequest,
    NewSessionRequest, PermissionOption, PermissionOptionId, PermissionOptionKind, PromptRequest,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
    SessionConfigSelectOptions, SessionId, SessionNotification, SessionUpdate,
    SetSessionConfigOptionRequest, StopReason, TextContent,
};
use agent_client_protocol::{Agent, Client, ConnectionTo, Dispatch, Error as SdkError};
use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::transport::StdioTransport;
use super::{ModelInfo, ResidentWorker, TurnResult, WorkerPhase, WorkerPool, WorkerStatus};
use crate::config::{AgentConfig, PermissionMode};
use crate::state::{SessionRecord, StateStore};
use crate::types::{ChatKey, TurnKey};

const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
const BACKOFF_RESET_AFTER: Duration = Duration::from_secs(60);
const SHUTDOWN_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Next restart delay after a failure that followed `current`: double,
/// capped at [`BACKOFF_MAX`].
fn next_backoff(current: Duration) -> Duration {
    if current >= BACKOFF_MAX / 2 {
        BACKOFF_MAX
    } else {
        current * 2
    }
}

/// Delay before the next restart: a generation that stayed healthy for at
/// least [`BACKOFF_RESET_AFTER`] resets the sequence to the initial delay.
fn restart_delay(current: Duration, healthy_for: Duration) -> Duration {
    if healthy_for >= BACKOFF_RESET_AFTER {
        BACKOFF_INITIAL
    } else {
        current
    }
}

/// Choose the permission option offered for `mode`, if any:
///
/// * auto-approve prefers `AllowOnce`, then `AllowAlways`;
/// * deny-all prefers `RejectOnce`, then `RejectAlways`.
///
/// Returns `None` when the agent offered no matching option, which the
/// caller answers with a `Cancelled` outcome.
fn choose_permission_option(
    mode: PermissionMode,
    options: &[PermissionOption],
) -> Option<PermissionOptionId> {
    let preferred = match mode {
        PermissionMode::Ask => return None,
        PermissionMode::AutoApprove => [
            PermissionOptionKind::AllowOnce,
            PermissionOptionKind::AllowAlways,
        ],
        PermissionMode::DenyAll => [
            PermissionOptionKind::RejectOnce,
            PermissionOptionKind::RejectAlways,
        ],
    };
    for kind in preferred {
        if let Some(option) = options.iter().find(|option| option.kind == kind) {
            return Some(option.option_id.clone());
        }
    }
    None
}

fn permission_response(
    mode: PermissionMode,
    options: &[PermissionOption],
) -> RequestPermissionResponse {
    match choose_permission_option(mode, options) {
        Some(option_id) => RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new(option_id),
        )),
        None => RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled),
    }
}

fn model_info(options: &[SessionConfigOption]) -> Option<ModelInfo> {
    use agent_client_protocol::schema::v1::SessionConfigOptionCategory;

    let is_model_option = |option: &SessionConfigOption, prefer_category: bool| {
        if prefer_category {
            option.category == Some(SessionConfigOptionCategory::Model)
        } else {
            option.id.0.to_lowercase().contains("model")
                || option.name.to_lowercase().contains("model")
        }
    };
    let select_values = |option: &SessionConfigOption| -> Option<(String, Vec<String>)> {
        let SessionConfigKind::Select(select) = &option.kind else {
            return None;
        };
        let mut values = Vec::new();
        match &select.options {
            SessionConfigSelectOptions::Ungrouped(list) => {
                values.extend(list.iter().map(|item| item.value.0.to_string()));
            }
            SessionConfigSelectOptions::Grouped(groups) => {
                for group in groups {
                    values.extend(group.options.iter().map(|item| item.value.0.to_string()));
                }
            }
            _ => {}
        }
        Some((select.current_value.0.to_string(), values))
    };

    for prefer_category in [true, false] {
        for option in options {
            if !is_model_option(option, prefer_category) {
                continue;
            }
            let Some((current, values)) = select_values(option) else {
                continue;
            };
            return Some(ModelInfo {
                current,
                choices: values,
                config_id: option.id.clone(),
            });
        }
    }
    None
}

fn model_is_current(info: &ModelInfo, model: &str) -> Result<bool> {
    if !info.choices.iter().any(|value| value == model) {
        bail!(
            "model `{model}` is not among the advertised model options ({})",
            info.choices.join(", ")
        );
    }
    Ok(info.current == model)
}

#[derive(Clone)]
struct SessionSlot {
    memory_pending: bool,
    model: Option<ModelInfo>,
    session_id: Option<SessionId>,
    prompting: bool,
    cancelled: bool,
    prompt_lock: Arc<tokio::sync::Mutex<()>>,
}

impl SessionSlot {
    fn new() -> Self {
        Self {
            memory_pending: false,
            model: None,
            session_id: None,
            prompting: false,
            cancelled: false,
            prompt_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

struct ActivePrompt {
    text: Arc<Mutex<String>>,
    approval: Option<super::Approval>,
    end: CancellationToken,
}

impl Drop for ActivePrompt {
    fn drop(&mut self) {
        self.end.cancel();
    }
}

struct Inner {
    phase: WorkerPhase,
    started_at: Option<Instant>,
    ready_at: Option<Instant>,
    generation: u64,
    connection: Option<ConnectionTo<Agent>>,
    load_supported: bool,
    sessions: HashMap<ChatKey, SessionSlot>,
    collectors: HashMap<SessionId, ActivePrompt>,
}

impl Inner {
    fn slot(&mut self, chat: &ChatKey) -> &mut SessionSlot {
        self.sessions
            .entry(chat.clone())
            .or_insert_with(SessionSlot::new)
    }
}

struct Shared {
    config: AgentConfig,
    scrub_env: Arc<[String]>,
    /// Absolute workspace path used as both the child cwd and the ACP
    /// session cwd.
    cwd: std::path::PathBuf,
    state: Arc<dyn StateStore>,
    inner: Mutex<Inner>,
    shutdown: CancellationToken,
    ready: Notify,
    pid_slot: Arc<Mutex<Option<u32>>>,
}

impl Shared {
    fn new(config: AgentConfig, scrub_env: Arc<[String]>, state: Arc<dyn StateStore>) -> Self {
        let cwd =
            std::fs::canonicalize(&config.home_dir).unwrap_or_else(|_| config.home_dir.clone());
        Self {
            config,
            scrub_env,
            cwd,
            state,
            inner: Mutex::new(Inner {
                phase: WorkerPhase::Starting,
                started_at: None,
                ready_at: None,
                generation: 0,
                connection: None,
                load_supported: false,
                sessions: HashMap::new(),
                collectors: HashMap::new(),
            }),
            shutdown: CancellationToken::new(),
            ready: Notify::new(),
            pid_slot: Arc::new(Mutex::new(None)),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn turn_key(&self, chat: &ChatKey) -> TurnKey {
        TurnKey {
            agent: self.config.name.clone(),
            chat: chat.clone(),
        }
    }

    fn chat_lock(&self, chat: &ChatKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut inner = self.lock_inner();
        inner.slot(chat).prompt_lock.clone()
    }

    fn append_text(&self, session_id: &SessionId, text: &str) {
        let collector = {
            let inner = self.lock_inner();
            inner.collectors.get(session_id).map(|p| p.text.clone())
        };
        if let Some(collector) = collector {
            let mut buffer = collector.lock().unwrap_or_else(|e| e.into_inner());
            buffer.push_str(text);
        }
        // No collector registered: this is replay history from
        // `session/load` (or stray output) and is deliberately ignored.
    }

    fn prompting_sessions(&self) -> Vec<SessionId> {
        self.lock_inner().collectors.keys().cloned().collect()
    }

    /// Discard everything bound to the finished child generation: the
    /// connection, loaded session ids and live collectors. Prompt tasks
    /// observe the transport failure themselves and fail without replay.
    fn clear_generation(&self, phase: WorkerPhase) {
        let mut inner = self.lock_inner();
        inner.connection = None;
        inner.load_supported = false;
        inner.collectors.clear();
        for slot in inner.sessions.values_mut() {
            slot.session_id = None;
            slot.model = None;
            slot.prompting = false;
            slot.cancelled = false;
        }
        inner.phase = phase;
        inner.started_at = None;
        inner.ready_at = None;
        drop(inner);
        self.ready.notify_waiters();
    }
}

struct Supervisor {
    shared: Arc<Shared>,
}

impl Supervisor {
    async fn wait_ready(&self) -> Result<(ConnectionTo<Agent>, u64, bool)> {
        loop {
            if self.shared.shutdown.is_cancelled() {
                bail!(
                    "agent `{}` worker is shutting down",
                    self.shared.config.name
                );
            }
            let notified = self.shared.ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            {
                let inner = self.shared.lock_inner();
                if inner.phase == WorkerPhase::Ready
                    && let Some(connection) = &inner.connection
                {
                    return Ok((connection.clone(), inner.generation, inner.load_supported));
                }
            }
            tokio::select! {
                biased;
                _ = self.shared.shutdown.cancelled() => {
                    bail!(
                        "agent `{}` worker is shutting down",
                        self.shared.config.name
                    );
                }
                _ = notified => {}
            }
        }
    }

    async fn rpc_new_session(
        connection: &ConnectionTo<Agent>,
        cwd: &std::path::Path,
    ) -> Result<(SessionId, Option<Vec<SessionConfigOption>>)> {
        let response = connection
            .send_request(NewSessionRequest::new(cwd.to_path_buf()))
            .block_task()
            .await
            .map_err(|e| anyhow::anyhow!("session/new failed: {e}"))?;
        Ok((response.session_id, response.config_options))
    }

    async fn apply_model(
        connection: &ConnectionTo<Agent>,
        session_id: &SessionId,
        info: ModelInfo,
        model: &str,
    ) -> Result<ModelInfo> {
        if model_is_current(&info, model)? {
            return Ok(info);
        }
        let request = SetSessionConfigOptionRequest::new(
            session_id.clone(),
            info.config_id,
            SessionConfigOptionValue::value_id(model.to_owned()),
        );
        let response = connection
            .send_request(request)
            .block_task()
            .await
            .map_err(|e| anyhow::anyhow!("setting model `{model}` failed: {e}"))?;
        let updated =
            model_info(&response.config_options).context("agent omitted model after switch")?;
        if updated.current != model {
            bail!(
                "agent kept model `{}` instead of `{model}`",
                updated.current
            );
        }
        Ok(updated)
    }

    /// Establish (or reuse) the ACP session for `chat` in the current
    /// generation. Callers hold the per-chat prompt lock, so different
    /// chats may establish concurrently over the one connection.
    async fn ensure_session(
        &self,
        chat: ChatKey,
        force_new: bool,
    ) -> Result<(ConnectionTo<Agent>, SessionId, u64)> {
        let (connection, generation, load_supported) = self.wait_ready().await?;

        if !force_new {
            let existing = {
                let inner = self.shared.lock_inner();
                inner
                    .sessions
                    .get(&chat)
                    .and_then(|slot| slot.session_id.clone())
            };
            if let Some(session_id) = existing {
                return Ok((connection, session_id, generation));
            }
        }

        let cwd = self.shared.cwd.clone();
        let record = self
            .shared
            .state
            .session_record(&self.shared.turn_key(&chat))?;
        let override_id = record.as_ref().and_then(|r| r.model.clone());
        let persisted = record.filter(|_| !force_new).map(|r| r.session_id);

        let (session_id, config_options, is_new) = match (persisted, load_supported) {
            (Some(persisted_id), true) => {
                let request = LoadSessionRequest::new(persisted_id.clone(), cwd.clone());
                match connection.send_request(request).block_task().await {
                    Ok(response) => (persisted_id, response.config_options, false),
                    Err(error) => {
                        if self.shared.shutdown.is_cancelled() {
                            bail!(
                                "agent `{}` worker is shutting down",
                                self.shared.config.name
                            );
                        }
                        tracing::warn!(
                            agent = %self.shared.config.name,
                            session_id = %persisted_id,
                            error = %error,
                            "session/load rejected; falling back to session/new"
                        );
                        let (session_id, config_options) =
                            Self::rpc_new_session(&connection, &cwd).await?;
                        (session_id, config_options, true)
                    }
                }
            }
            _ => {
                let (session_id, config_options) = Self::rpc_new_session(&connection, &cwd).await?;
                (session_id, config_options, true)
            }
        };

        // Apply the configured model before the session is usable, and
        // persist a fresh id before publishing it as live.
        let mut info = model_info(config_options.as_deref().unwrap_or_default());
        if let Some(model) = override_id.as_ref().or(self.shared.config.model.as_ref()) {
            let selector = info.with_context(|| {
                format!("agent does not advertise a model config option for `{model}`")
            })?;
            info = Some(Self::apply_model(&connection, &session_id, selector, model).await?);
        }
        if is_new {
            self.shared
                .state
                .save_session(SessionRecord {
                    model: override_id,
                    key: self.shared.turn_key(&chat),
                    session_id: session_id.clone(),
                })
                .await
                .with_context(|| {
                    format!(
                        "failed to persist new session for agent `{}`",
                        self.shared.config.name
                    )
                })?;
        }

        {
            let mut inner = self.shared.lock_inner();
            if inner.generation != generation || inner.connection.is_none() {
                bail!(
                    "agent `{}` session establishment was interrupted by a worker restart",
                    self.shared.config.name
                );
            }
            let slot = inner.slot(&chat);
            slot.session_id = Some(session_id.clone());
            slot.memory_pending = is_new;
            slot.model = info;
        }
        Ok((connection, session_id, generation))
    }

    fn mark_prompting(&self, chat: &ChatKey) {
        let mut inner = self.shared.lock_inner();
        let slot = inner.slot(chat);
        slot.prompting = true;
        slot.cancelled = false;
    }

    async fn prompt_inner(
        &self,
        chat: ChatKey,
        text: String,
        approval: Option<super::Approval>,
    ) -> Result<TurnResult> {
        let channel = chat.channel;
        let chat = self.shared.config.session_scope.key(chat);
        let lock = self.shared.chat_lock(&chat);
        let _guard = lock.lock().await;
        if self.shared.shutdown.is_cancelled() {
            bail!(
                "agent `{}` worker is shutting down",
                self.shared.config.name
            );
        }
        self.mark_prompting(&chat);

        let (connection, session_id, generation) =
            match self.ensure_session(chat.clone(), false).await {
                Ok(established) => established,
                Err(error) => {
                    self.shared.lock_inner().slot(&chat).prompting = false;
                    return Err(error);
                }
            };

        // Register the collector by session before `session/prompt` so
        // chunks streamed while the request is pending are captured in
        // order, and only live agent text chunks are appended.
        let collector = Arc::new(Mutex::new(String::new()));
        let inject = self.shared.lock_inner().slot(&chat).memory_pending;
        let prompt = if inject {
            crate::memory::preamble(&self.shared.cwd) + &text
        } else {
            text.clone()
        };
        let request = PromptRequest::new(
            session_id.clone(),
            vec![ContentBlock::Text(TextContent::new(prompt))],
        );
        // Order the synchronous SDK enqueue with /stop. Otherwise cancel
        // can overtake the prompt between the flag check and send_request.
        let end = self.shared.shutdown.child_token();
        let _scope = end.clone().drop_guard();
        let pending = {
            let mut inner = self.shared.lock_inner();
            if inner.generation != generation || inner.connection.is_none() {
                bail!("worker restarted before prompt");
            }
            let slot = inner.slot(&chat);
            if slot.cancelled || self.shared.shutdown.is_cancelled() {
                slot.prompting = false;
                return Ok(TurnResult::Cancelled);
            }
            slot.prompting = true;
            slot.memory_pending = false;
            if inner.collectors.contains_key(&session_id) {
                inner.slot(&chat).prompting = false;
                bail!("duplicate active ACP session");
            }
            inner.collectors.insert(
                session_id.clone(),
                ActivePrompt {
                    text: collector.clone(),
                    approval,
                    end,
                },
            );
            connection.send_request(request)
        };
        let response = pending.block_task().await;
        let cancelled = {
            let mut inner = self.shared.lock_inner();
            if inner.generation == generation {
                inner.collectors.remove(&session_id);
            }
            let slot = inner.slot(&chat);
            slot.prompting = false;
            std::mem::take(&mut slot.cancelled)
        };

        match response {
            Ok(response) => {
                if cancelled || response.stop_reason == StopReason::Cancelled {
                    Ok(TurnResult::Cancelled)
                } else {
                    let reply =
                        std::mem::take(&mut *collector.lock().unwrap_or_else(|e| e.into_inner()));
                    if let Err(error) =
                        crate::memory::append_turn(&self.shared.cwd, channel, &text, &reply).await
                    {
                        tracing::warn!(%error, "cannot append conversation");
                    }
                    Ok(TurnResult::Completed(reply))
                }
            }
            Err(error) => {
                if cancelled {
                    Ok(TurnResult::Cancelled)
                } else {
                    Err(anyhow::anyhow!("agent prompt failed: {error}"))
                }
            }
        }
    }

    async fn new_session_inner(&self, chat: ChatKey) -> Result<SessionId> {
        let lock = self.shared.chat_lock(&chat);
        let _guard = lock.lock().await;
        let (_, session_id, _) = self.ensure_session(chat, true).await?;
        Ok(session_id)
    }

    async fn cancel_inner(&self, chat: ChatKey) -> Result<bool> {
        // Separate control path: never waits for the per-chat prompt lock
        // or for readiness; it only marks the slot and notifies the agent.
        let mut inner = self.shared.lock_inner();
        let connection = inner.connection.clone();
        let session_id = {
            let Some(slot) = inner.sessions.get_mut(&chat) else {
                return Ok(false);
            };
            if !slot.prompting {
                return Ok(false);
            }
            slot.cancelled = true;
            slot.session_id
                .clone()
                .filter(|id| inner.collectors.contains_key(id))
        };
        if let (Some(connection), Some(session_id)) = (connection, session_id) {
            if let Some(prompt) = inner.collectors.get(&session_id) {
                prompt.end.cancel();
            }
            connection
                .send_notification(CancelNotification::new(session_id))
                .map_err(|e| anyhow::anyhow!("session/cancel notification failed: {e}"))?;
        }
        // Without a live session yet, the recorded `cancelled` flag makes
        // the prompt abort before sending (or report Cancelled).
        Ok(true)
    }
}

impl ResidentWorker for Supervisor {
    fn model(&self, chat: ChatKey, id: Option<String>) -> BoxFuture<'_, Result<ModelInfo>> {
        Box::pin(async move {
            let chat = self.shared.config.session_scope.key(chat);
            let lock = self.shared.chat_lock(&chat);
            let _guard = lock.lock().await;
            let (connection, session_id, generation) =
                self.ensure_session(chat.clone(), false).await?;
            let info = self.shared.lock_inner().slot(&chat).model.clone().context(
                "model selection unsupported: agent does not advertise a model config option",
            )?;
            let Some(id) = id else { return Ok(info) };
            let updated = Self::apply_model(&connection, &session_id, info, &id).await?;
            {
                let mut inner = self.shared.lock_inner();
                if inner.generation != generation || inner.connection.is_none() {
                    bail!("worker restarted during model switch");
                }
                inner.slot(&chat).model = Some(updated.clone());
            }
            self.shared
                .state
                .save_session(SessionRecord {
                    key: self.shared.turn_key(&chat),
                    session_id,
                    model: Some(id),
                })
                .await
                .context("model changed but could not be saved")?;
            Ok(updated)
        })
    }

    fn prompt(&self, chat: ChatKey, text: String) -> BoxFuture<'_, Result<TurnResult>> {
        Box::pin(self.prompt_inner(chat, text, None))
    }

    fn prompt_with_approval(
        &self,
        chat: ChatKey,
        text: String,
        approval: Option<super::Approval>,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        Box::pin(self.prompt_inner(chat, text, approval))
    }

    fn new_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<SessionId>> {
        Box::pin(self.new_session_inner(self.shared.config.session_scope.key(chat)))
    }

    fn cancel(&self, chat: ChatKey) -> BoxFuture<'_, Result<bool>> {
        Box::pin(self.cancel_inner(self.shared.config.session_scope.key(chat)))
    }

    fn status(&self, chat: &ChatKey) -> WorkerStatus {
        let chat = &self.shared.config.session_scope.key(chat.clone());
        let inner = self.shared.lock_inner();
        let slot = inner.sessions.get(chat);
        let phase = inner.phase;
        let session_id = slot.and_then(|slot| slot.session_id.clone()).or_else(|| {
            self.shared
                .state
                .session(&self.shared.turn_key(chat))
                .ok()
                .flatten()
        });
        let prompting = slot.map(|slot| slot.prompting).unwrap_or(false);
        let pid = *self
            .shared
            .pid_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let uptime = if pid.is_some() {
            inner.started_at.map(|started| started.elapsed())
        } else {
            None
        };
        WorkerStatus {
            phase,
            pid,
            uptime,
            session_id,
            prompting,
        }
    }
}

fn record_session_notification(shared: &Shared, notification: SessionNotification) {
    if let SessionUpdate::ConfigOptionUpdate(update) = &notification.update
        && let Some(slot) = shared
            .lock_inner()
            .sessions
            .values_mut()
            .find(|s| s.session_id.as_ref() == Some(&notification.session_id))
    {
        slot.model = model_info(&update.config_options);
    }
    if let SessionUpdate::AgentMessageChunk(chunk) = notification.update
        && let ContentBlock::Text(text) = chunk.content
    {
        shared.append_text(&notification.session_id, &text.text);
    }
}

/// Handle one incoming dispatch while requests may be pending: route
/// responses to their waiters, collect streamed agent text, and answer
/// permission requests according to the configured mode. This runs on the
/// SDK dispatch loop, so it never blocks: it only takes brief locks and
/// responds immediately.
async fn handle_dispatch(
    shared: Weak<Shared>,
    generation: u64,
    permission_mode: PermissionMode,
    dispatch: Dispatch,
) -> Result<(), SdkError> {
    match dispatch {
        Dispatch::Response(result, router) => router.route_with_result(result),
        Dispatch::Notification(message) => {
            if message.method == "session/update" {
                match serde_json::from_value::<SessionNotification>(message.params) {
                    Ok(notification) => {
                        if let Some(shared) = shared.upgrade() {
                            record_session_notification(&shared, notification);
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "ignoring malformed session/update");
                    }
                }
            }
            Ok(())
        }
        Dispatch::Request(message, responder) => {
            if message.method == "session/request_permission" {
                let tool = match message.params["toolCall"]["kind"].as_str() {
                    Some("read") => "read",
                    Some("edit") => "edit",
                    Some("delete") => "delete",
                    Some("move") => "move",
                    Some("search") => "search",
                    Some("execute") => "execute",
                    Some("think") => "think",
                    Some("fetch") => "fetch",
                    Some("switch_mode") => "switch_mode",
                    _ => "other",
                };
                match serde_json::from_value::<RequestPermissionRequest>(message.params) {
                    Ok(request) if permission_mode == PermissionMode::Ask => {
                        let pending = shared.upgrade().and_then(|worker| {
                            let inner = worker.lock_inner();
                            if inner.generation != generation {
                                return None;
                            }
                            let active = inner.collectors.get(&request.session_id)?;
                            let option = request
                                .options
                                .iter()
                                .find(|o| o.kind == PermissionOptionKind::AllowOnce)?;
                            if request
                                .options
                                .iter()
                                .filter(|o| o.option_id == option.option_id)
                                .count()
                                != 1
                            {
                                return None;
                            }
                            Some((
                                active.approval.clone()?,
                                active.end.clone(),
                                option.option_id.clone(),
                            ))
                        });
                        tokio::spawn(async move {
                            let mut outcome = RequestPermissionOutcome::Cancelled;
                            if let Some((ask, end, id)) = pending {
                                let allowed = tokio::select! {
                                    biased;
                                    _=end.cancelled()=>false,
                                    answer=ask(tool)=>answer,
                                };
                                if allowed && !end.is_cancelled() {
                                    outcome = RequestPermissionOutcome::Selected(
                                        SelectedPermissionOutcome::new(id),
                                    );
                                }
                            }
                            if let Ok(value) =
                                serde_json::to_value(RequestPermissionResponse::new(outcome))
                            {
                                let _ = responder.respond(value);
                            }
                        });
                        Ok(())
                    }
                    Ok(request) => {
                        let response = permission_response(permission_mode, &request.options);
                        let value = serde_json::to_value(response)
                            .map_err(SdkError::into_internal_error)?;
                        responder.respond(value)
                    }
                    Err(error) => responder.respond_with_error(SdkError::invalid_params().data(
                        format!("invalid session/request_permission params: {error}"),
                    )),
                }
            } else {
                responder.respond_with_error(
                    SdkError::method_not_found()
                        .data(format!("unsupported agent request `{}`", message.method)),
                )
            }
        }
    }
}

async fn run_generation(shared: Arc<Shared>, generation: u64) -> Result<()> {
    let config = &shared.config;
    if config.command.is_empty() {
        bail!("agent `{}` has an empty command", config.name);
    }
    let close_stdin = CancellationToken::new();
    let transport = StdioTransport::new(
        config,
        &shared.scrub_env,
        &shared.cwd,
        Arc::clone(&shared.pid_slot),
        close_stdin.clone(),
    );

    let dispatch_shared = Arc::downgrade(&shared);
    let permission_mode = config.permission_mode;
    let agent_name = config.name.clone();

    let foreground_shared = Arc::clone(&shared);
    Client
        .builder()
        .name(agent_name.clone())
        .on_receive_dispatch(
            {
                async move |dispatch: Dispatch, _connection| {
                    handle_dispatch(
                        dispatch_shared.clone(),
                        generation,
                        permission_mode,
                        dispatch,
                    )
                    .await
                }
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
        .connect_with(transport, async move |connection: ConnectionTo<Agent>| {
            let drain = async {
                // send_notification queues into the SDK outgoing actor.
                // Give it a poll before sealing the transport's write half.
                tokio::task::yield_now().await;
                close_stdin.cancel();
                let _ = tokio::time::timeout(
                    super::transport::SHUTDOWN_GRACE_PERIOD,
                    connection.incoming_closed(),
                )
                .await;
            };
            if foreground_shared.shutdown.is_cancelled() {
                drain.await;
                return Ok(());
            }
            let initialize = InitializeRequest::new(ProtocolVersion::V1).client_info(
                Implementation::new("acpclaw", env!("CARGO_PKG_VERSION")).title("acpclaw"),
            );
            let request = connection.send_request(initialize).block_task();
            tokio::pin!(request);
            let response = tokio::select! {
                biased;
                _ = foreground_shared.shutdown.cancelled() => {
                    drain.await;
                    return Ok(());
                },
                response = &mut request => response?,
            };
            if response.protocol_version != ProtocolVersion::V1 {
                return Err(SdkError::invalid_request().data(format!(
                    "unsupported ACP protocol version: {}",
                    response.protocol_version
                )));
            }
            {
                let mut inner = foreground_shared.lock_inner();
                if inner.generation == generation {
                    inner.connection = Some(connection.clone());
                    inner.load_supported = response.agent_capabilities.load_session;
                    inner.phase = WorkerPhase::Ready;
                    inner.ready_at = Some(Instant::now());
                    // `started_at` was stamped by the supervisor when this
                    // generation began, so uptime covers the whole child
                    // lifetime, including startup.
                }
            }
            foreground_shared.ready.notify_waiters();
            tracing::info!(agent = %foreground_shared.config.name, "agent worker ready");

            tokio::select! {
                biased;
                _ = foreground_shared.shutdown.cancelled() => {
                    // Best effort: tell the agent to cancel in-flight turns
                    // before the connection (and the child's stdin) closes.
                    for session_id in foreground_shared.prompting_sessions() {
                        let _ = connection.send_notification(CancelNotification::new(session_id));
                    }
                    drain.await;
                    Ok(())
                }
                _ = connection.incoming_closed() => Ok(()),
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("agent `{agent_name}` connection ended: {e}"))?;
    Ok(())
}

#[cfg(unix)]
async fn kill_and_reap(pid: Option<u32>) {
    let Some(pid) = pid else {
        return;
    };
    let Some(pid_obj) = rustix::process::Pid::from_raw(pid.cast_signed()) else {
        return;
    };
    let _ = rustix::process::kill_process_group(pid_obj, rustix::process::Signal::KILL);
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match rustix::process::waitpid(Some(pid_obj), rustix::process::WaitOptions::NOHANG) {
            // Reaped (by us or by the runtime's child waiter racing us).
            Ok(Some(_)) => break,
            Ok(None) => {
                if Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => break,
        }
    }
}

#[cfg(not(unix))]
async fn kill_and_reap(_pid: Option<u32>) {}

async fn run_supervisor(shared: Arc<Shared>) {
    let mut backoff = BACKOFF_INITIAL;
    loop {
        if shared.shutdown.is_cancelled() {
            break;
        }
        let generation_started = Instant::now();
        let generation = {
            let mut inner = shared.lock_inner();
            *pid_slot(&shared) = None;
            inner.generation += 1;
            inner.phase = WorkerPhase::Starting;
            inner.started_at = Some(generation_started);
            inner.generation
        };
        shared.ready.notify_waiters();

        let result = run_generation(Arc::clone(&shared), generation).await;

        let pid = pid_slot(&shared).take();
        if shared.shutdown.is_cancelled() {
            shared.clear_generation(WorkerPhase::Stopping);
            // The transport guard has already signalled the process group
            // on drop; make sure nothing survives and the child is reaped.
            kill_and_reap(pid).await;
            break;
        }
        match &result {
            Ok(()) => {
                tracing::warn!(
                    agent = %shared.config.name,
                    generation,
                    "agent worker connection ended unexpectedly; restarting"
                );
            }
            Err(error) => {
                tracing::warn!(
                    agent = %shared.config.name,
                    generation,
                    error = %error,
                    "agent worker failed; restarting"
                );
            }
        }
        let healthy_for = shared
            .lock_inner()
            .ready_at
            .map(|t| t.elapsed())
            .unwrap_or_default();
        shared.clear_generation(WorkerPhase::Backoff);
        kill_and_reap(pid).await;

        let delay = restart_delay(backoff, healthy_for);
        tokio::select! {
            biased;
            _ = shared.shutdown.cancelled() => {
                shared.clear_generation(WorkerPhase::Stopping);
                break;
            }
            _ = tokio::time::sleep(delay) => {}
        }
        backoff = next_backoff(delay);
    }
    {
        let mut inner = shared.lock_inner();
        inner.phase = WorkerPhase::Stopping;
        inner.connection = None;
    }
    *pid_slot(&shared) = None;
    shared.ready.notify_waiters();
    tracing::info!(agent = %shared.config.name, "agent worker supervisor stopped");
}

fn pid_slot(shared: &Shared) -> MutexGuard<'_, Option<u32>> {
    shared.pid_slot.lock().unwrap_or_else(|e| e.into_inner())
}

struct SupervisorRef {
    shared: Arc<Shared>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct PoolImpl {
    map: HashMap<String, Arc<dyn ResidentWorker>>,
    supervisors: Vec<SupervisorRef>,
}

impl WorkerPool for PoolImpl {
    fn worker(&self, agent: &str) -> Option<Arc<dyn ResidentWorker>> {
        self.map.get(agent).cloned()
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            // Stop every supervisor first so backoff sleeps and startups
            // are interrupted in parallel, then join them.
            for supervisor in &self.supervisors {
                supervisor.shared.shutdown.cancel();
                supervisor.shared.ready.notify_waiters();
            }
            for supervisor in &self.supervisors {
                let task = supervisor
                    .task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                let Some(task) = task else {
                    continue;
                };
                tokio::pin!(task);
                match tokio::time::timeout(SHUTDOWN_JOIN_TIMEOUT, &mut task).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) if error.is_cancelled() => {}
                    Ok(Err(error)) => {
                        tracing::warn!(error = %error, "agent worker supervisor task failed");
                    }
                    Err(_) => {
                        tracing::warn!("agent worker supervisor did not stop in time; aborting");
                        task.abort();
                        let _ = (&mut task).await;
                    }
                }
            }
            Ok(())
        })
    }
}

pub(super) async fn start_pool(
    agents: &[AgentConfig],
    scrub_env: Vec<String>,
    state: Arc<dyn StateStore>,
) -> Result<Arc<dyn WorkerPool>> {
    let scrub_env: Arc<[String]> = scrub_env.into();
    let mut map: HashMap<String, Arc<dyn ResidentWorker>> = HashMap::new();
    let mut pending = Vec::new();
    for agent in agents {
        if agent.command.is_empty() {
            bail!("agent `{}` has an empty command", agent.name);
        }
        crate::memory::ensure_memory_scaffold(&agent.home_dir)
            .with_context(|| format!("cannot initialize memory for agent `{}`", agent.name))?;
        let shared = Arc::new(Shared::new(
            agent.clone(),
            Arc::clone(&scrub_env),
            Arc::clone(&state),
        ));
        let worker: Arc<dyn ResidentWorker> = Arc::new(Supervisor {
            shared: Arc::clone(&shared),
        });
        if map.insert(agent.name.clone(), worker).is_some() {
            bail!("duplicate agent `{}`", agent.name);
        }
        pending.push(shared);
    }
    // Validate the entire pool before spawning, so an invalid later entry
    // cannot leave earlier supervisors running without a pool handle.
    let mut supervisors = Vec::new();
    for shared in pending {
        let task = tokio::spawn(run_supervisor(Arc::clone(&shared)));
        supervisors.push(SupervisorRef {
            shared,
            task: Mutex::new(Some(task)),
        });
    }
    Ok(Arc::new(PoolImpl { map, supervisors }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::{
        PermissionOption as Opt, SessionConfigId, SessionConfigOptionCategory,
        SessionConfigSelectOption, SessionConfigValueId,
    };

    fn option(id: &str, kind: PermissionOptionKind) -> Opt {
        Opt::new(PermissionOptionId::new(id), id.to_string(), kind)
    }

    #[test]
    fn permission_choice_prefers_once_then_always() {
        let options = vec![
            option("allow-always-id", PermissionOptionKind::AllowAlways),
            option("allow-once-id", PermissionOptionKind::AllowOnce),
            option("reject-once-id", PermissionOptionKind::RejectOnce),
        ];
        assert_eq!(
            choose_permission_option(PermissionMode::AutoApprove, &options)
                .unwrap()
                .0
                .as_ref(),
            "allow-once-id"
        );
        assert_eq!(
            choose_permission_option(PermissionMode::DenyAll, &options)
                .unwrap()
                .0
                .as_ref(),
            "reject-once-id"
        );
    }

    #[test]
    fn permission_choice_falls_back_and_cancels_when_missing() {
        let only_always = vec![
            option("a", PermissionOptionKind::AllowAlways),
            option("r", PermissionOptionKind::RejectOnce),
        ];
        assert_eq!(
            choose_permission_option(PermissionMode::AutoApprove, &only_always)
                .unwrap()
                .0
                .as_ref(),
            "a"
        );
        let only_reject_always = vec![
            option("a", PermissionOptionKind::AllowOnce),
            option("r", PermissionOptionKind::RejectAlways),
        ];
        assert_eq!(
            choose_permission_option(PermissionMode::DenyAll, &only_reject_always)
                .unwrap()
                .0
                .as_ref(),
            "r"
        );

        // No matching kind at all: cancelled outcome, whichever mode.
        let rejects_only = vec![option("r", PermissionOptionKind::RejectOnce)];
        assert!(choose_permission_option(PermissionMode::AutoApprove, &rejects_only).is_none());
        let allows_only = vec![option("a", PermissionOptionKind::AllowOnce)];
        assert!(choose_permission_option(PermissionMode::DenyAll, &allows_only).is_none());
        assert!(choose_permission_option(PermissionMode::AutoApprove, &[]).is_none());
        match permission_response(PermissionMode::AutoApprove, &rejects_only).outcome {
            RequestPermissionOutcome::Cancelled => {}
            other => panic!("expected cancelled, got {other:?}"),
        }
    }

    #[test]
    fn backoff_doubles_and_is_capped() {
        assert_eq!(next_backoff(Duration::from_secs(1)), Duration::from_secs(2));
        assert_eq!(next_backoff(Duration::from_secs(2)), Duration::from_secs(4));
        assert_eq!(
            next_backoff(Duration::from_secs(32)),
            Duration::from_secs(60)
        );
        assert_eq!(
            next_backoff(Duration::from_secs(60)),
            Duration::from_secs(60)
        );
        assert_eq!(
            next_backoff(Duration::from_secs(600)),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn backoff_resets_after_a_healthy_generation() {
        assert_eq!(
            restart_delay(Duration::from_secs(16), Duration::from_secs(59)),
            Duration::from_secs(16)
        );
        assert_eq!(
            restart_delay(Duration::from_secs(16), Duration::from_secs(60)),
            Duration::from_secs(1)
        );
        assert_eq!(
            restart_delay(Duration::from_secs(16), Duration::from_secs(600)),
            Duration::from_secs(1)
        );
    }

    fn model_option(current: &str) -> SessionConfigOption {
        SessionConfigOption::select(
            SessionConfigId::new("model"),
            "Model",
            SessionConfigValueId::new(current),
            vec![
                SessionConfigSelectOption::new("default-model", "Default"),
                SessionConfigSelectOption::new("mock-model-1", "Mock 1"),
            ],
        )
        .category(SessionConfigOptionCategory::Model)
    }

    #[test]
    fn find_model_option_matches_advertised_value() {
        let options = vec![model_option("default-model")];
        let info = model_info(&options).unwrap();
        let current = model_is_current(&info, "mock-model-1").unwrap();
        assert_eq!(info.config_id.0.as_ref(), "model");
        assert!(!current);

        let options = vec![model_option("mock-model-1")];
        let current = model_is_current(&model_info(&options).unwrap(), "mock-model-1").unwrap();
        assert!(current);
    }

    #[test]
    fn find_model_option_rejects_unadvertised_models() {
        // Wanted model is not among the advertised choices.
        let options = vec![model_option("default-model")];
        let err = model_is_current(&model_info(&options).unwrap(), "nope").unwrap_err();
        assert!(format!("{err:#}").contains("model"), "{err:#}");
        assert!(format!("{err:#}").contains("nope"), "{err:#}");

        // No model option advertised at all.
        let other = SessionConfigOption::select(
            SessionConfigId::new("mode"),
            "Mode",
            SessionConfigValueId::new("x"),
            vec![SessionConfigSelectOption::new("x", "X")],
        );
        assert!(model_info(&[other]).is_none());
    }
}
