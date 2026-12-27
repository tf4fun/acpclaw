//! Resident worker supervisors: one supervisor task per configured agent.
//!
//! Each supervisor owns one child-process generation at a time, drives the
//! ACP connection for it, publishes the connection for prompt callers, and
//! restarts the child with capped exponential backoff after an unexpected
//! exit. Sessions are established lazily per chat key on first use of a
//! generation (`session/load` of the persisted id when supported, falling
//! back to `session/new`), so queued jobs simply wait for readiness.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, Implementation, InitializeRequest, LoadSessionRequest,
    NewSessionRequest, PermissionOption, PermissionOptionId, PermissionOptionKind, PromptRequest,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
    SessionConfigSelectOptions, SessionId, SessionNotification, SessionUpdate,
    SetSessionConfigOptionRequest, StopReason, TextContent, ToolCallUpdate,
};
use agent_client_protocol::{Agent, Client, ConnectionTo, Dispatch, Error as SdkError};
use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::transport::StdioTransport;
use super::{
    ModelInfo, ResidentWorker, TurnCancelled, TurnResult, WorkerPhase, WorkerPool, WorkerStatus,
};
use crate::config::{AgentConfig, PermissionMode};
use crate::state::{PreviousSession, SessionPreview, SessionRecord, StateStore};
use crate::types::{ChatKey, ChatType, TurnKey};

const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
const BACKOFF_RESET_AFTER: Duration = Duration::from_secs(60);
const INITIALIZE_TIMEOUT: Duration = Duration::from_secs(30);
const CANCEL_GRACE: Duration = Duration::from_secs(3);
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

// A selected response only carries an ID. If that ID occurs twice the
// receiver cannot know which permission kind we intended.
fn unique_permission_id(
    options: &[PermissionOption],
    option: &PermissionOption,
) -> Option<PermissionOptionId> {
    (options
        .iter()
        .filter(|other| other.option_id == option.option_id)
        .count()
        == 1)
        .then(|| option.option_id.clone())
}

// An unattended ask may refuse this operation only. Never choose a
// permanent policy, an ambiguous ID or one of several distinct rejections.
fn single_rejection(options: &[PermissionOption]) -> Option<PermissionOptionId> {
    let mut rejects = options
        .iter()
        .filter(|o| o.kind == PermissionOptionKind::RejectOnce);
    let option = rejects.next()?;
    if rejects.next().is_some() {
        return None;
    }
    unique_permission_id(options, option)
}

/// Choose the permission option offered for `mode`, if any:
///
/// * auto-approve prefers `AllowOnce`, then `AllowAlways`;
/// * deny-all prefers `RejectOnce`, then `RejectAlways`.
/// * ask without an approver can only reject once.
///
/// Returns `None` when the agent offered no matching option, which the
/// caller answers with a `Cancelled` outcome.
fn choose_permission_option(
    mode: PermissionMode,
    options: &[PermissionOption],
) -> Option<PermissionOptionId> {
    let preferred = match mode {
        PermissionMode::Ask => return single_rejection(options),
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
            return unique_permission_id(options, option);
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

#[derive(Default)]
struct SessionSlot {
    // These survive a worker generation. Never fall back to an older
    // session or model just because its replacement could not be saved.
    unsaved: Option<SessionRecord>,
    // Active storage faults, and whether each was already announced in chat.
    warnings: BTreeMap<&'static str, bool>,
    usage: Option<String>,
    tools: Option<crate::mcp::Session>,
    memory_pending: bool,
    model: Option<ModelInfo>,
    model_notice: Option<String>,
    lost_context: bool,
    missed_approval: bool,
    session_id: Option<SessionId>,
    // The turn belongs to the chat FIFO and can outlive a child generation.
    stop: Option<CancellationToken>,
    prompt_lock: Arc<tokio::sync::Mutex<()>>,
}

impl SessionSlot {
    fn warn_if(&mut self, active: bool, message: &'static str) {
        if active {
            self.warnings.entry(message).or_default();
        } else {
            self.warnings.remove(message);
        }
    }
}

struct ActivePrompt {
    denied: bool,
    missed_approval: bool,
    plan: Option<String>,
    chat: ChatKey,
    _tools: Option<crate::mcp::Lease>,
    previews: super::preview::Previews,
    message_id: Option<agent_client_protocol::schema::v1::MessageId>,
    after_tool: bool,
    new_step: bool,
    text: Arc<Mutex<super::Reply>>,
    context: super::PromptContext,
    end: CancellationToken,
}

impl ActivePrompt {
    fn tool(&mut self, update: ToolCallUpdate, initial: bool) {
        self.after_tool = true;
        self.new_step |= initial;
        if let Some(observe) = &mut self.context.progress {
            observe(
                &update.tool_call_id,
                initial.then(|| update.fields.kind.unwrap_or_default()),
                update.fields.status,
            );
        }
        self.previews.update(update);
    }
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
    restart: CancellationToken,
    connection: Option<ConnectionTo<Agent>>,
    load_supported: bool,
    images_supported: bool,
    sessions: HashMap<ChatKey, SessionSlot>,
    collectors: HashMap<SessionId, ActivePrompt>,
}

impl Inner {
    fn slot(&mut self, chat: &ChatKey) -> &mut SessionSlot {
        self.sessions.entry(chat.clone()).or_default()
    }
}

struct Shared {
    tools: Option<Arc<crate::mcp::Hub>>,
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
    fn new(
        config: AgentConfig,
        scrub_env: Arc<[String]>,
        state: Arc<dyn StateStore>,
        tools: Option<Arc<crate::mcp::Hub>>,
    ) -> Self {
        let cwd =
            std::fs::canonicalize(&config.home_dir).unwrap_or_else(|_| config.home_dir.clone());
        Self {
            tools,
            config,
            scrub_env,
            cwd,
            state,
            inner: Mutex::new(Inner {
                phase: WorkerPhase::Starting,
                started_at: None,
                ready_at: None,
                generation: 0,
                restart: CancellationToken::new(),
                connection: None,
                load_supported: false,
                images_supported: false,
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

    fn session_record(&self, chat: &ChatKey) -> Result<Option<SessionRecord>> {
        if let Some(latest) = self
            .lock_inner()
            .sessions
            .get(chat)
            .and_then(|s| s.unsaved.clone())
        {
            return Ok(Some(latest));
        }
        self.state.session_record(&self.turn_key(chat))
    }

    // The chat lock serializes writes to one key. Keep the latest failed
    // update in that same slot until a completed turn can flush it.
    async fn remember(&self, record: SessionRecord) {
        let chat = record.key.chat.clone();
        let read_only = self.state.sessions_read_only();
        let pending = if read_only {
            Some(record)
        } else if let Err(error) = self.state.save_session(record.clone()).await {
            tracing::warn!(%error, "session only in memory, retrying on completion");
            Some(record)
        } else {
            None
        };
        let mut inner = self.lock_inner();
        let slot = inner.slot(&chat);
        slot.warn_if(
            pending.is_some() && !read_only,
            "sessions.json 写入失败，当前会话仅在内存中。后续回合将重试。",
        );
        slot.unsaved = pending;
    }

    fn startup_warnings(&self) -> Vec<&'static str> {
        let mut warnings = Vec::new();
        if self.config.tools && self.tools.is_none() {
            warnings.push("MCP 工具不可用，请检查 mcp.sock 并重启。");
        }
        if self.state.sessions_read_only() {
            warnings.push("sessions.json 无法读取，当前会话仅在内存中。请修复文件并重启。");
        }
        warnings
    }

    fn chat_lock(&self, chat: &ChatKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut inner = self.lock_inner();
        let slot = inner.slot(chat);
        for message in self.startup_warnings() {
            slot.warn_if(true, message);
        }
        slot.prompt_lock.clone()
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
        inner.images_supported = false;
        inner.collectors.clear();
        for slot in inner.sessions.values_mut() {
            slot.session_id = None;
            slot.tools = None;
            slot.model = None;
            slot.usage = None;
        }
        inner.phase = phase;
        inner.started_at = None;
        inner.ready_at = None;
        drop(inner);
        self.ready.notify_waiters();
    }
}

/// Registered while holding the per-chat lock, including during startup
/// and backoff. Only this turn can remove its cancellation token.
struct Turn<'a> {
    shared: &'a Shared,
    chat: ChatKey,
    stop: CancellationToken,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        // Also unregister on errors or if the caller drops the future.
        let _ = self.finish();
    }
}

impl Turn<'_> {
    /// End the cancellable part under the same lock as /stop. A stop
    /// acknowledged before this point wins over a concurrent response.
    fn finish(&self) -> Result<(), TurnCancelled> {
        self.shared.lock_inner().slot(&self.chat).stop = None;
        if self.stop.is_cancelled() {
            Err(TurnCancelled)
        } else {
            Ok(())
        }
    }

    /// No session/prompt has been sent yet. Dropping an in-flight SDK
    /// request sends its request-level cancellation notification.
    async fn setup<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(TurnCancelled.into()),
            result = work => result,
        }
    }
}

struct Supervisor {
    shared: Arc<Shared>,
}

enum SessionStart {
    Current,
    New,
    Resume(PreviousSession),
}

impl Supervisor {
    fn check_running(&self) -> Result<()> {
        anyhow::ensure!(
            !self.shared.shutdown.is_cancelled(),
            "agent `{}` worker is shutting down",
            self.shared.config.name
        );
        Ok(())
    }

    async fn begin_turn(&self, chat: ChatKey) -> Result<Turn<'_>> {
        let chat = self.shared.config.session_scope.key(chat);
        let guard = self.shared.chat_lock(&chat).lock_owned().await;
        self.check_running()?;
        let stop = CancellationToken::new();
        self.shared.lock_inner().slot(&chat).stop = Some(stop.clone());
        Ok(Turn {
            shared: &self.shared,
            chat,
            stop,
            _guard: guard,
        })
    }

    async fn wait_ready(&self) -> Result<(ConnectionTo<Agent>, u64, bool)> {
        loop {
            self.check_running()?;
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
            // Both wakeups recheck shutdown before accepting a connection.
            let _ = self.shared.shutdown.run_until_cancelled(notified).await;
        }
    }

    async fn rpc_session(
        &self,
        connection: &ConnectionTo<Agent>,
        persisted: Option<SessionId>,
        key: &TurnKey,
        tools: &mut Option<crate::mcp::Session>,
        strict: bool,
    ) -> Result<(SessionId, Option<Vec<SessionConfigOption>>, bool)> {
        if let Some(session_id) = persisted {
            let request = LoadSessionRequest::new(session_id.clone(), self.shared.cwd.clone())
                .mcp_servers(tools.iter().map(crate::mcp::Session::server).collect());
            match connection.send_request(request).block_task().await {
                Ok(response) => return Ok((session_id, response.config_options, false)),
                Err(error) if strict => bail!("session/load failed: {error}"),
                Err(error) => {
                    self.check_running()?;
                    tracing::warn!(
                        agent = %self.shared.config.name,
                        %session_id,
                        %error,
                        "session/load rejected; falling back to session/new"
                    );
                    // A failed load may still have launched a relay.
                    *tools = self.shared.tools.as_ref().map(|hub| hub.issue(key.clone()));
                }
            }
        }
        let response = connection
            .send_request(
                NewSessionRequest::new(self.shared.cwd.clone())
                    .mcp_servers(tools.iter().map(crate::mcp::Session::server).collect()),
            )
            .block_task()
            .await
            .map_err(|e| anyhow::anyhow!("session/new failed: {e}"))?;
        Ok((response.session_id, response.config_options, true))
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
        turn: &Turn<'_>,
        start: SessionStart,
    ) -> Result<(ConnectionTo<Agent>, SessionId, u64)> {
        let chat = &turn.chat;
        let (connection, generation, load_supported) = turn.setup(self.wait_ready()).await?;

        let switching = !matches!(start, SessionStart::Current);
        if !switching
            && let Some(session_id) = self.shared.lock_inner().slot(chat).session_id.clone()
        {
            return Ok((connection, session_id, generation));
        }

        let key = self.shared.turn_key(chat);
        let record = self.shared.session_record(chat)?;
        let target = match start {
            SessionStart::Resume(target) => {
                anyhow::ensure!(load_supported, "agent no longer supports session/load");
                Some(target)
            }
            _ => None,
        };
        let was_empty = target.is_none() && record.as_ref().is_some_and(|r| r.empty);
        let resuming = !switching && record.is_some() && !was_empty;
        let mut override_id = record.as_ref().and_then(|r| r.model.clone());
        let persisted = match &target {
            Some(old) => Some(old.session_id.clone()),
            None if !switching && load_supported => record.as_ref().map(|r| r.session_id.clone()),
            None => None,
        };
        let mut tools = self.shared.tools.as_ref().map(|hub| hub.issue(key.clone()));
        let (session_id, config_options, is_new) = turn
            .setup(self.rpc_session(&connection, persisted, &key, &mut tools, target.is_some()))
            .await?;

        // Only discard a saved /model choice that is no longer offered.
        // Configuration errors and failed switches must still surface.
        let mut info = model_info(config_options.as_deref().unwrap_or_default());
        // An agent can replay a stale override. Older files lack a session
        // default, so try the same chat's known initial model as a fallback.
        let original = target.as_ref().and_then(|t| {
            let choices = &info.as_ref()?.choices;
            t.initial_model
                .iter()
                .chain(&record.as_ref()?.initial_model)
                .find(|id| choices.contains(id))
        });
        let initial_model = original
            .cloned()
            .or_else(|| info.as_ref().map(|m| m.current.clone()));
        let retired = override_id.take_if(|id| {
            info.as_ref()
                .is_none_or(|selector| !selector.choices.contains(id))
        });
        if let Some(model) = override_id
            .as_ref()
            .or(self.shared.config.model.as_ref())
            .or(original)
        {
            let selector = info.with_context(|| {
                format!("agent does not advertise a model config option for `{model}`")
            })?;
            info = Some(
                turn.setup(Self::apply_model(&connection, &session_id, selector, model))
                    .await?,
            );
        }
        // Commit only after load and model selection both succeeded.
        // From here keep the chat lock through publication and persistence.
        if switching {
            turn.finish()?;
        }

        {
            let mut inner = self.shared.lock_inner();
            if inner.generation != generation || inner.connection.is_none() {
                bail!(
                    "agent `{}` session establishment was interrupted by a worker restart",
                    self.shared.config.name
                );
            }
            let slot = inner.slot(chat);
            slot.tools = tools;
            slot.session_id = Some(session_id.clone());
            slot.memory_pending = is_new || was_empty;
            slot.lost_context |= resuming && is_new;
            slot.usage = None;
            if let Some(retired) = &retired {
                let fallback = info
                    .as_ref()
                    .map_or("agent default", |m| m.current.as_str());
                tracing::warn!(agent = %self.shared.config.name, %retired, %fallback, "saved model unavailable");
                slot.model_notice = Some(format!(
                    "Saved model `{retired}` is unavailable. Fell back to `{fallback}`."
                ));
            }
            slot.model = info;
        }
        if is_new || target.is_some() || retired.is_some() {
            let mut previous = Vec::new();
            let mut preview = target.and_then(|t| t.preview);
            if let Some(old) = record {
                previous = old.previous;
                previous.retain(|r| r.session_id != session_id && r.session_id != old.session_id);
                if old.session_id == session_id {
                    preview = old.preview;
                } else if !old.empty && chat.chat_type == ChatType::Dm {
                    previous.insert(
                        0,
                        PreviousSession {
                            session_id: old.session_id,
                            initial_model: old.initial_model,
                            preview: old.preview,
                        },
                    );
                }
                previous.truncate(5);
            }
            self.shared
                .remember(SessionRecord {
                    empty: is_new || was_empty,
                    initial_model,
                    model: override_id,
                    key,
                    session_id: session_id.clone(),
                    preview,
                    previous,
                })
                .await;
        }
        Ok((connection, session_id, generation))
    }

    async fn prompt_inner(
        &self,
        chat: ChatKey,
        text: String,
        context: super::PromptContext,
    ) -> Result<TurnResult> {
        let sender = context.sender.clone();
        let title_start = context.title_start;
        let mut sent_at = None;
        let turn = self.begin_turn(chat.clone()).await?;
        // Shutdown may have missed this turn while it waited for the chat lock.
        if context.shutdown.is_cancelled() {
            return Ok(TurnResult::Cancelled);
        }
        let scheduled = context.scheduled.is_some();
        let prompt = if scheduled {
            format!(
                "{text}\n[Scheduled run] This is an unattended run. If nothing needs the user's attention, reply only [SILENT]."
            )
        } else {
            text.clone()
        };
        let result = async {
            let session = self.ensure_session(&turn, SessionStart::Current).await?;
            self.prompt_rpc(&turn, session, &prompt, context, &mut sent_at)
                .await
        }
        .await;
        // Keep the chat lock through the transcript write.
        let cancelled = turn.finish().is_err();
        // Keep the whole turn on record even if the chat only gets its conclusion.
        let transcript = match &result {
            Ok(TurnResult::Completed(reply)) => Some(&reply.text),
            Ok(TurnResult::Partial(text)) => Some(text),
            _ => None,
        };
        // A cancelled or timed-out prompt can already be in the agent's
        // history. Never promote an unsent prompt or an ordinary RPC error.
        if let Some(at) = sent_at
            && (cancelled || transcript.is_some())
            && let Ok(Some(mut record)) = self.shared.session_record(&turn.chat)
            && (record.empty || self.shared.lock_inner().slot(&turn.chat).unsaved.is_some())
        {
            if record.empty && turn.chat.chat_type == ChatType::Dm {
                let first = match text[title_start..].trim_start().lines().next() {
                    _ if scheduled => "[定时任务]",
                    Some(line) if !line.starts_with("[Attachment ") => line,
                    _ => "[附件]",
                };
                let title: String = super::clean_summary(first).chars().take(40).collect();
                record.preview = Some(SessionPreview { at, title });
            }
            record.empty = false;
            self.shared.remember(record).await;
        }
        if cancelled {
            return Ok(TurnResult::Cancelled);
        }
        if let Some(reply) = transcript {
            let write = crate::memory::append_turn(
                &self.shared.cwd,
                &chat,
                sender.as_deref(),
                &text,
                reply,
            )
            .await;
            self.shared.lock_inner().slot(&turn.chat).warn_if(
                write.is_err(),
                "上次对话记录未能完整写入，请检查 conversations 目录。",
            );
            if let Err(error) = write {
                tracing::warn!(%error, "cannot append conversation");
            }
        }
        result
    }

    async fn prompt_rpc(
        &self,
        turn: &Turn<'_>,
        (connection, session_id, generation): (ConnectionTo<Agent>, SessionId, u64),
        text: &str,
        mut context: super::PromptContext,
        sent_at: &mut Option<u64>,
    ) -> Result<TurnResult> {
        let chat = &turn.chat;

        // Register the collector by session before `session/prompt` so
        // chunks streamed while the request is pending are captured in
        // order, and only live agent text chunks are appended.
        let collector = Arc::new(Mutex::new(super::Reply::default()));
        let (inject, images_supported) = {
            let mut inner = self.shared.lock_inner();
            (inner.slot(chat).memory_pending, inner.images_supported)
        };
        let prompt = if inject {
            let home = self.shared.cwd.clone();
            let (context, incomplete) = turn
                .setup(async move {
                    Ok(tokio::task::spawn_blocking(move || crate::memory::preamble(&home)).await?)
                })
                .await?;
            self.shared.lock_inner().slot(chat).warn_if(
                incomplete,
                "记忆文件未能完整读取，请检查 memory 目录，修复后使用 /new。",
            );
            context + text
        } else {
            text.to_owned()
        };
        let mut blocks = vec![ContentBlock::Text(TextContent::new(prompt))];
        let images = std::mem::take(&mut context.images);
        if images_supported && !images.is_empty() {
            blocks = turn
                .setup(async move {
                    Ok(tokio::task::spawn_blocking(move || {
                        use agent_client_protocol::schema::v1::ImageContent;
                        use base64::{Engine, engine::general_purpose::STANDARD};
                        for image in images {
                            blocks.push(ContentBlock::Image(ImageContent::new(
                                STANDARD.encode(image.data),
                                image.mime,
                            )));
                        }
                        blocks
                    })
                    .await?)
                })
                .await?;
        } else {
            drop(images);
        }
        let request = PromptRequest::new(session_id.clone(), blocks);
        // Order the synchronous SDK enqueue with /stop. Otherwise cancel
        // can overtake the prompt between the stop check and send_request.
        let end = self.shared.shutdown.child_token();
        let _scope = end.clone().drop_guard();
        let pending = {
            let mut inner = self.shared.lock_inner();
            if inner.generation != generation || inner.connection.is_none() {
                bail!("worker restarted before prompt");
            }
            if turn.stop.is_cancelled() || self.shared.shutdown.is_cancelled() {
                return Ok(TurnResult::Cancelled);
            }
            if inner.collectors.contains_key(&session_id) {
                bail!("duplicate active ACP session");
            }
            let slot = inner.slot(chat);
            slot.memory_pending = false;
            let lease = slot
                .tools
                .as_ref()
                .zip(context.tools.take())
                .map(|(s, h)| s.activate(&self.shared.turn_key(chat), h, end.clone()));
            inner.collectors.insert(
                session_id.clone(),
                ActivePrompt {
                    denied: false,
                    missed_approval: false,
                    plan: None,
                    chat: chat.clone(),
                    _tools: lease,
                    previews: Default::default(),
                    message_id: None,
                    after_tool: false,
                    new_step: false,
                    text: collector.clone(),
                    context,
                    end,
                },
            );
            *sent_at = Some(
                std::time::UNIX_EPOCH
                    .elapsed()
                    .unwrap_or_default()
                    .as_secs(),
            );
            connection.send_request(request)
        };
        let response = pending.block_task();
        tokio::pin!(response);
        let response = tokio::select! {
            biased;
            result = &mut response => result,
            _ = turn.stop.cancelled() => {
                // Give a cooperative agent time to end this exact prompt.
                // On timeout seal the old connection before releasing the
                // FIFO, so late output cannot reach the following turn.
                match tokio::time::timeout(CANCEL_GRACE, &mut response).await {
                    Ok(result) => result,
                    Err(_) => {
                        let mut inner = self.shared.lock_inner();
                        if inner.generation == generation && inner.connection.take().is_some() {
                            inner.restart.cancel();
                        }
                        return Ok(TurnResult::Cancelled);
                    }
                }
            }
        };
        let (denied, saving_memory, scheduled) = {
            let mut inner = self.shared.lock_inner();
            if inner.generation == generation
                && let Some(a) = inner.collectors.remove(&session_id)
            {
                let scheduled = a.context.scheduled.is_some();
                if !turn.stop.is_cancelled()
                    && !scheduled
                    && !a.context.saving_memory
                    && a.missed_approval
                {
                    inner.slot(chat).missed_approval = true;
                }
                (a.denied, a.context.saving_memory, scheduled)
            } else {
                (false, false, false)
            }
        };
        let response = response.map_err(|error| anyhow::anyhow!("agent prompt failed: {error}"))?;
        if denied && (saving_memory || response.stop_reason == StopReason::Cancelled) {
            // A real /stop still wins in prompt_inner via turn.finish().
            bail!("agent operation denied and turn could not complete");
        }
        let reply = std::mem::take(&mut *collector.lock().unwrap_or_else(|e| e.into_inner()));
        let (reason, limited) = match response.stop_reason {
            StopReason::Cancelled
                if turn.stop.is_cancelled() || self.shared.shutdown.is_cancelled() =>
            {
                return Ok(TurnResult::Cancelled);
            }
            StopReason::Cancelled => bail!("agent cancelled the turn without a /stop request"),
            StopReason::EndTurn => return Ok(TurnResult::Completed(reply)),
            StopReason::MaxTokens => ("max_tokens，已达到输出上限", true),
            StopReason::MaxTurnRequests => ("max_turn_requests，已达到请求次数上限", true),
            StopReason::Refusal => ("refusal，agent 拒绝继续，本轮不会进入下轮上下文", false),
            _ => ("未知的停止原因", false),
        };
        let reply = reply.text;
        if saving_memory || reply.trim().is_empty() || (scheduled && !limited) {
            bail!("agent 未完成本轮（{reason}）");
        }
        if limited {
            return Ok(TurnResult::Partial(format!(
                "{reply}\n（部分回复：{reason}）"
            )));
        }
        bail!("agent 未完成本轮（{reason}）。部分回复如下\n{reply}")
    }

    async fn save_memory(&self, turn: &Turn<'_>) -> Result<Option<SessionId>> {
        let session = self.ensure_session(turn, SessionStart::Current).await?;
        if self
            .shared
            .session_record(&turn.chat)?
            .is_some_and(|r| r.empty)
        {
            // Loading was unsupported or failed. We already have a fresh session.
            return Ok(Some(session.1));
        }
        // No delivery, approval prompt, MCP lease or transcript for this turn.
        let result = self.prompt_rpc(turn,session,
            "[Save memory] Before this session ends, update memory/index.md and linked topic files with durable facts, preferences and decisions from this conversation. Skip transient details and secrets. Do not take other actions or send a message.",
            super::PromptContext { saving_memory: true, ..Default::default() }, &mut None).await?;
        if turn.stop.is_cancelled() || matches!(result, TurnResult::Cancelled) {
            bail!("memory save cancelled");
        }
        Ok(None)
    }

    async fn new_session_inner(&self, chat: ChatKey) -> Result<super::SessionReset> {
        let mut turn = self.begin_turn(chat).await?;
        let mut memory_failed = false;
        if self.shared.config.save_memory_on_new
            && self
                .shared
                .session_record(&turn.chat)?
                .is_some_and(|r| !r.empty)
        {
            let result = {
                let save = self.save_memory(&turn);
                tokio::pin!(save);
                tokio::select! {
                    biased;
                    result=&mut save=>result,
                    _=tokio::time::sleep(Duration::from_secs(120))=>{
                        memory_failed = true;
                        tracing::warn!(agent=%self.shared.config.name,"memory save timed out");
                        let _=self.cancel_inner(turn.chat.clone()).await;
                        save.await
                    }
                }
            };
            match result {
                Ok(Some(session_id)) => {
                    return Ok(super::SessionReset {
                        session_id,
                        memory_failed: true,
                    });
                }
                Err(error) => {
                    memory_failed = true;
                    tracing::warn!(%error,"could not save memory before /new");
                }
                Ok(None) => {}
            }
            // /stop during the save skips just that part. Keep the FIFO lock
            // and arm a separate cancellation scope for session/new.
            turn.stop = CancellationToken::new();
            self.shared.lock_inner().slot(&turn.chat).stop = Some(turn.stop.clone());
        }
        let (_, session_id, _) = self.ensure_session(&turn, SessionStart::New).await?;
        Ok(super::SessionReset {
            session_id,
            memory_failed,
        })
    }

    async fn cancel_inner(&self, chat: ChatKey) -> Result<bool> {
        // Separate control path: never waits for the per-chat prompt lock
        // or for readiness; it only marks the slot and notifies the agent.
        let inner = &mut *self.shared.lock_inner();
        let Some(slot) = inner.sessions.get(&chat) else {
            return Ok(false);
        };
        let Some(stop) = &slot.stop else {
            return Ok(false);
        };
        if stop.is_cancelled() {
            return Ok(true);
        }
        stop.cancel();
        if let (Some(connection), Some(session_id)) = (&inner.connection, &slot.session_id)
            && let Some(prompt) = inner.collectors.get_mut(session_id)
        {
            prompt.context.progress = None;
            prompt.end.cancel();
            connection
                .send_notification(CancelNotification::new(session_id.clone()))
                .map_err(|e| anyhow::anyhow!("session/cancel notification failed: {e}"))?;
        }
        Ok(true)
    }
}

impl ResidentWorker for Supervisor {
    fn storage_warnings(&self, chat: &ChatKey) -> Vec<&'static str> {
        let chat = self.shared.config.session_scope.key(chat.clone());
        let inner = self.shared.lock_inner();
        match inner.sessions.get(&chat) {
            Some(slot) => slot.warnings.keys().copied().collect(),
            None => self.shared.startup_warnings(),
        }
    }

    fn take_notice(&self, chat: &ChatKey) -> Option<String> {
        let chat = self.shared.config.session_scope.key(chat.clone());
        let mut inner = self.shared.lock_inner();
        let slot = inner.sessions.get_mut(&chat)?;
        let mut notices = Vec::new();
        for (&warning, reported) in &mut slot.warnings {
            if !std::mem::replace(reported, true) {
                notices.push(warning.to_owned());
            }
        }
        if let Some(text) = slot.model_notice.take() {
            notices.push(text);
        }
        if std::mem::take(&mut slot.lost_context) {
            notices.push("未能恢复旧会话，已开始新会话。此前的对话可能不在上下文中。".into());
        }
        if std::mem::take(&mut slot.missed_approval) {
            notices
                .push("未能完成审批，相关操作未获授权。请检查审批资格、选项和 60 秒时限。".into());
        }
        (!notices.is_empty()).then(|| notices.join("\n"))
    }

    fn model(&self, chat: ChatKey, id: Option<String>) -> BoxFuture<'_, Result<ModelInfo>> {
        Box::pin(async move {
            let turn = self.begin_turn(chat).await?;
            let chat = &turn.chat;
            let (connection, session_id, generation) =
                self.ensure_session(&turn, SessionStart::Current).await?;
            let info = self.shared.lock_inner().slot(chat).model.clone().context(
                "model selection unsupported: agent does not advertise a model config option",
            )?;
            let Some(id) = id else {
                turn.finish()?;
                return Ok(info);
            };
            let mut record = self
                .shared
                .session_record(chat)?
                .context("session record missing")?;
            if record.initial_model.is_none() && record.model.as_ref() != Some(&info.current) {
                record.initial_model = Some(info.current.clone());
            }
            // Some agents (including Claude) advertise a literal "default".
            let reset = id == "reset" || (id == "default" && !info.choices.contains(&id));
            record.model = (!reset).then_some(id);
            let explicit = record.model.as_ref().or(self.shared.config.model.as_ref());
            if explicit.is_none()
                && record
                    .initial_model
                    .as_ref()
                    .is_none_or(|m| !info.choices.contains(m))
            {
                // A legacy file may have only the override and load can echo
                // it. Query a fresh selector without tools or a prompt.
                let mut tools = None;
                let query = self.rpc_session(&connection, None, &record.key, &mut tools, false);
                let (_, options, _) = turn.setup(query).await?;
                record.initial_model =
                    model_info(options.as_deref().unwrap_or_default()).map(|m| m.current);
            }
            let target = explicit
                .or(record.initial_model.as_ref())
                .context("agent 未提供默认模型")?;
            let updated = turn
                .setup(Self::apply_model(&connection, &session_id, info, target))
                .await?;
            // Persist a confirmed switch even if /stop raced its response.
            let finished = turn.finish();
            {
                let mut inner = self.shared.lock_inner();
                if inner.generation != generation || inner.connection.is_none() {
                    bail!("worker restarted during model switch");
                }
                inner.slot(chat).model = Some(updated.clone());
            }
            self.shared.remember(record).await;
            finished?;
            Ok(updated)
        })
    }

    fn prompt(&self, chat: ChatKey, text: String) -> BoxFuture<'_, Result<TurnResult>> {
        Box::pin(self.prompt_inner(chat, text, Default::default()))
    }

    fn prompt_with_approval(
        &self,
        chat: ChatKey,
        text: String,
        approval: Option<super::Approval>,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        self.prompt_with_context(
            chat,
            text,
            super::PromptContext {
                approval,
                ..Default::default()
            },
        )
    }

    fn prompt_with_context(
        &self,
        chat: ChatKey,
        text: String,
        context: super::PromptContext,
    ) -> BoxFuture<'_, Result<TurnResult>> {
        Box::pin(self.prompt_inner(chat, text, context))
    }

    fn new_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<SessionId>> {
        Box::pin(async move { Ok(self.new_session_inner(chat).await?.session_id) })
    }

    fn reset_session(&self, chat: ChatKey) -> BoxFuture<'_, Result<super::SessionReset>> {
        Box::pin(self.new_session_inner(chat))
    }

    fn resume<'a>(
        &'a self,
        chat: ChatKey,
        number: Option<usize>,
        timezone: &'a str,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let turn = self.begin_turn(chat).await?;
            anyhow::ensure!(
                turn.chat.chat_type == ChatType::Dm,
                "群聊和共享会话不支持恢复。"
            );
            let (_, _, supported) = turn.setup(self.wait_ready()).await?;
            anyhow::ensure!(supported, "当前 agent 不支持恢复会话。");
            let recent = self
                .shared
                .session_record(&turn.chat)?
                .map(|r| r.previous)
                .unwrap_or_default();
            if let Some(n) = number {
                anyhow::ensure!(
                    (1..=5).contains(&n) && n <= recent.len(),
                    "编号无效。发送 /resume 查看会话。"
                );
                if let Err(error) = self
                    .ensure_session(&turn, SessionStart::Resume(recent[n - 1].clone()))
                    .await
                {
                    if error.is::<TurnCancelled>() {
                        return Err(error);
                    }
                    tracing::warn!(%error, "could not resume requested session");
                    bail!("恢复失败，已保留当前会话。");
                }
                return Ok(format!("已恢复第 {n} 个会话。"));
            }
            turn.finish()?;
            if recent.is_empty() {
                return Ok("暂无可恢复的会话。".into());
            }
            let mut list = "最近的会话（发送 /resume 1 恢复第一个）".to_owned();
            for (i, old) in recent.iter().take(5).enumerate() {
                let preview = match &old.preview {
                    Some(p) => format!(
                        "{} {}",
                        crate::scheduler::display(p.at, timezone),
                        super::clean_summary(&p.title)
                    ),
                    None => "早期会话（时间未知，无摘要）".into(),
                };
                list.push_str(&format!("\n{}. {preview}", i + 1));
            }
            Ok(list)
        })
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
        let prompting = slot.is_some_and(|slot| slot.stop.is_some());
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
        let plan = session_id
            .as_ref()
            .and_then(|id| inner.collectors.get(id))
            .and_then(|p| p.plan.clone());
        WorkerStatus {
            plan,
            usage: slot.and_then(|s| s.usage.clone()),
            phase,
            pid,
            uptime,
            session_id,
            prompting,
        }
    }
}

fn record_session_notification(
    shared: &Shared,
    generation: u64,
    notification: SessionNotification,
) {
    let mut inner = shared.lock_inner();
    if inner.generation != generation {
        return;
    }
    let id = &notification.session_id;
    if let SessionUpdate::ConfigOptionUpdate(update) = &notification.update
        && let Some(slot) = inner
            .sessions
            .values_mut()
            .find(|s| s.session_id.as_ref() == Some(id))
    {
        slot.model = model_info(&update.config_options);
    }
    // Ignore session/load replay and stray updates.
    let Some(active) = inner.collectors.get_mut(id) else {
        return;
    };
    match notification.update {
        SessionUpdate::Plan(plan) => {
            use agent_client_protocol::schema::v1::PlanEntryStatus;
            active.plan = plan
                .entries
                .iter()
                .enumerate()
                .find(|(_, e)| e.status == PlanEntryStatus::InProgress)
                .map(|(i, entry)| {
                    let text: String = super::preview::clean_summary(&entry.content)
                        .chars()
                        .take(160)
                        .collect();
                    format!("{}/{} {}", i + 1, plan.entries.len(), text)
                });
        }
        SessionUpdate::UsageUpdate(update) => {
            let mut usage = format!("{}/{} tokens", update.used, update.size);
            if let Some(cost) = update.cost
                && cost.currency.len() == 3
                && cost.currency.bytes().all(|c| c.is_ascii_uppercase())
            {
                // Remove floating-point noise from cumulative costs without
                // rounding a genuine small charge down to zero.
                let mut amount = cost.amount;
                let rounded = (amount * 1e8).round() / 1e8;
                if (amount - rounded).abs() <= amount.abs() * f64::EPSILON * 2.0 {
                    amount = rounded;
                }
                usage.push_str(&format!(" ({amount} {})", cost.currency));
            }
            let chat = active.chat.clone();
            inner.slot(&chat).usage = Some(usage);
        }
        SessionUpdate::ToolCall(call) => active.tool(call.into(), true),
        SessionUpdate::ToolCallUpdate(update) => active.tool(update, false),
        SessionUpdate::AgentMessageChunk(chunk) => {
            let ContentBlock::Text(text) = chunk.content else {
                return;
            };
            if text.text.is_empty() {
                return;
            }
            let (boundary, same) = match (&active.message_id, &chunk.message_id) {
                (Some(previous), Some(current)) => (previous != current, previous == current),
                _ => (active.after_tool, false),
            };
            // Only a new call ends a step. Background progress, or a call
            // landing inside one message, must not cut a sentence in half.
            let step = !same && std::mem::take(&mut active.new_step);
            active.message_id = chunk.message_id;
            active.after_tool = false;
            active
                .text
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(&text.text, boundary, step);
        }
        _ => {}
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
                            record_session_notification(&shared, generation, notification);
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
                match serde_json::from_value::<RequestPermissionRequest>(message.params) {
                    Ok(request) => {
                        let Some(worker) = shared.upgrade() else {
                            return Ok(());
                        };
                        let mut inner = worker.lock_inner();
                        let current = inner.generation == generation;
                        let mut active = inner
                            .collectors
                            .get_mut(&request.session_id)
                            .filter(|active| current && !active.end.is_cancelled());
                        let scheduled = active
                            .as_deref()
                            .and_then(|a| a.context.scheduled.as_ref())
                            .cloned();
                        let mode = scheduled
                            .as_ref()
                            .and_then(|s| s.permission_mode)
                            .filter(|mode| permission_mode.permits(*mode))
                            .unwrap_or(permission_mode);
                        let pending = active.as_mut().and_then(|active| {
                            if mode != PermissionMode::Ask || scheduled.is_some() {
                                return None;
                            }
                            let unique = |kind| {
                                let option = request.options.iter().find(|o| o.kind == kind)?;
                                unique_permission_id(&request.options, option)
                            };
                            Some((
                                active.context.approval.clone()?,
                                active.end.clone(),
                                unique(PermissionOptionKind::AllowOnce)?,
                                single_rejection(&request.options),
                                active.previews.update(request.tool_call),
                            ))
                        });
                        if let Some((ask, end, allow, reject, details)) = pending {
                            use super::ApprovalDecision;
                            drop(inner);
                            tokio::spawn(async move {
                                let decision = tokio::select! {
                                    biased;
                                    _=end.cancelled()=>ApprovalDecision::Cancelled,
                                    answer=ask(details)=>answer,
                                };
                                let id = match decision {
                                    ApprovalDecision::Allow => Some(allow),
                                    ApprovalDecision::Deny => reject,
                                    ApprovalDecision::Cancelled => None,
                                };
                                // Serialize the answer with /stop and retirement of this generation.
                                let mut inner = worker.lock_inner();
                                if decision == ApprovalDecision::Cancelled
                                    && inner.generation == generation
                                    && !end.is_cancelled()
                                    && let Some(a) = inner.collectors.get_mut(&request.session_id)
                                {
                                    a.missed_approval = true;
                                }
                                let outcome = if let Some(id) = id
                                    && inner.generation == generation
                                    && !end.is_cancelled()
                                {
                                    RequestPermissionOutcome::Selected(
                                        SelectedPermissionOutcome::new(id),
                                    )
                                } else {
                                    RequestPermissionOutcome::Cancelled
                                };
                                if let Ok(value) =
                                    serde_json::to_value(RequestPermissionResponse::new(outcome))
                                {
                                    let _ = responder.respond(value);
                                }
                            });
                            return Ok(());
                        }
                        let response = if let Some(active) = active {
                            if mode == PermissionMode::Ask
                                && let Some(s) = scheduled
                            {
                                s.skipped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                            active.missed_approval |= mode == PermissionMode::Ask;
                            let response = permission_response(mode, &request.options);
                            active.denied |= mode != PermissionMode::AutoApprove
                                || matches!(response.outcome, RequestPermissionOutcome::Cancelled);
                            response
                        } else {
                            RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled)
                        };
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
            let response = tokio::select! {
                biased;
                _ = foreground_shared.shutdown.cancelled() => {
                    drain.await;
                    return Ok(());
                },
                response = tokio::time::timeout(INITIALIZE_TIMEOUT, request) => {
                    response.map_err(|_| SdkError::internal_error().data("initialize timed out"))??
                },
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
                    inner.images_supported = response.agent_capabilities.prompt_capabilities.image;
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

async fn run_supervisor(shared: Arc<Shared>) {
    let mut backoff = BACKOFF_INITIAL;
    loop {
        if shared.shutdown.is_cancelled() {
            break;
        }
        let generation_started = Instant::now();
        let restart = CancellationToken::new();
        let generation = {
            let mut inner = shared.lock_inner();
            *pid_slot(&shared) = None;
            inner.generation += 1;
            inner.restart = restart.clone();
            inner.phase = WorkerPhase::Starting;
            inner.started_at = Some(generation_started);
            inner.generation
        };
        shared.ready.notify_waiters();

        let result = tokio::select! {
            biased;
            _ = restart.cancelled() => Err(anyhow::anyhow!(
                "agent did not finish the prompt within {CANCEL_GRACE:?} of session/cancel"
            )),
            result = run_generation(Arc::clone(&shared), generation) => result,
        };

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
    server: Mutex<Option<crate::mcp::Server>>,
    map: HashMap<String, Arc<dyn ResidentWorker>>,
    supervisors: Vec<SupervisorRef>,
}

impl WorkerPool for PoolImpl {
    fn worker(&self, agent: &str) -> Option<Arc<dyn ResidentWorker>> {
        self.map.get(agent).cloned()
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.server.lock().unwrap().take();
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
    server: Option<crate::mcp::Server>,
) -> Result<Arc<dyn WorkerPool>> {
    let scrub_env: Arc<[String]> = scrub_env.into();
    let mut map: HashMap<String, Arc<dyn ResidentWorker>> = HashMap::new();
    let mut pending = Vec::new();
    for agent in agents {
        if agent.command.is_empty() {
            bail!("agent `{}` has an empty command", agent.name);
        }
        if let Err(error) = crate::memory::ensure_memory_scaffold(&agent.home_dir) {
            tracing::warn!(agent=%agent.name,%error,"cannot initialize memory, starting chat without unavailable notes");
        }
        let shared = Arc::new(Shared::new(
            agent.clone(),
            Arc::clone(&scrub_env),
            Arc::clone(&state),
            server
                .as_ref()
                .filter(|_| agent.tools)
                .map(|s| s.hub.clone()),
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
    Ok(Arc::new(PoolImpl {
        server: Mutex::new(server),
        map,
        supervisors,
    }))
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
    fn permission_choice_cancels_if_an_id_can_mean_both_allow_and_reject() {
        let options = [
            option("ambiguous", PermissionOptionKind::AllowOnce),
            option("ambiguous", PermissionOptionKind::RejectOnce),
            option("always", PermissionOptionKind::AllowAlways),
            option("never", PermissionOptionKind::RejectAlways),
        ];
        for mode in [PermissionMode::AutoApprove, PermissionMode::DenyAll] {
            assert!(matches!(
                permission_response(mode, &options).outcome,
                RequestPermissionOutcome::Cancelled
            ));
        }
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
