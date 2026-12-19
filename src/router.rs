mod approvals;
mod outbox;

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::acp::{TurnResult, WorkerPhase, WorkerPool};
use crate::channels::Channel;
use crate::config::Config;
use crate::scheduler;
use crate::types::{
    ChannelKind, ChatKey, InboundMessage, OutboundMessage, ReplyContext, SlashCommand, TurnKey,
};

mod queue;
use queue::{QueueHandle, enqueue};
mod recall;
mod reminders;

const DEDUP_TTL: Duration = Duration::from_secs(600);
const DEDUP_CAPACITY: usize = 4096;
/// Waiting jobs per turn key, in addition to the one active job.
const QUEUE_WAITING_CAPACITY: usize = 32;

/// Resolve the target agent for a message.
///
/// Pure precedence resolution only: an explicit route matching the chat id
/// wins, then a route matching the peer id, then the channel's
/// `default_agent`, then the global `default_agent`. Channel enablement,
/// the `allow_from` allowlist, empty-text handling and deduplication are
/// admission checks enforced by the router loop, not by this helper. Two
/// senders in one group resolve to the same `TurnKey` for a given agent.
/// Shared scope also folds different chats into that agent's queue.
pub fn route(config: &Config, message: &InboundMessage) -> Result<Option<TurnKey>> {
    let make = |agent: &str| Some(turn_key(config, agent, &message.chat));
    for agent in &config.agents {
        for route in &agent.routes {
            if route.channel == message.chat.channel
                && route.chat_id.as_deref() == Some(message.chat.chat_id.as_str())
            {
                return Ok(make(&agent.name));
            }
        }
    }
    for agent in &config.agents {
        for route in &agent.routes {
            if route.channel == message.chat.channel
                && route.peer_id.as_deref() == Some(message.peer_id.as_str())
            {
                return Ok(make(&agent.name));
            }
        }
    }
    let channel_default = match message.chat.channel {
        ChannelKind::Weixin => &config.channels.weixin.default_agent,
        ChannelKind::Qqbot => &config.channels.qqbot.default_agent,
    };
    if let Some(agent) = channel_default {
        return Ok(make(agent));
    }
    if let Some(agent) = &config.default_agent {
        return Ok(make(agent));
    }
    Ok(None)
}

fn turn_key(config: &Config, agent: &str, chat: &ChatKey) -> TurnKey {
    let scope = config
        .agents
        .iter()
        .find(|a| a.name == agent)
        .map(|a| a.session_scope)
        .unwrap_or_default();
    TurnKey {
        agent: agent.into(),
        chat: scope.key(chat.clone()),
    }
}

const HELP: &str = "/help 查看命令
/whoami 私聊查看自己的发送者 ID
/status 查看运行状态和排队数
/stop 停止当前请求，保留排队消息
/new 排队开启新会话
/model 查看当前和可用模型
/model <id> 排队切换模型
/jobs 查看定时任务和最近结果
私聊专用：
/queue 查看运行时长与我的待办
/clear 清空我的排队任务，不停止当前任务
/approve CODE 仅允许本次权限请求（ask）
/deny CODE 拒绝本次权限请求（ask）
/remind 10m 喝水
/remind daily 08:00 吃早餐（北京时间）
/reminders 查看提醒
/cancel <id> 取消提醒
/last 补领发送失败的回复
/recall 关键词 搜索记忆和历史（单主人）";

pub fn parse_command(text: &str) -> Option<SlashCommand> {
    match text.trim() {
        "/help" => Some(SlashCommand::Help),
        "/whoami" => Some(SlashCommand::Whoami),
        "/new" => Some(SlashCommand::New),
        "/stop" => Some(SlashCommand::Stop),
        "/status" => Some(SlashCommand::Status),
        "/jobs" => Some(SlashCommand::Jobs),
        "/model" => Some(SlashCommand::Model(None)),
        other => match other.split_once(char::is_whitespace) {
            Some(("/model", id)) => Some(SlashCommand::Model(Some(id.trim().into()))),
            _ => None,
        },
    }
}

/// Split `text` into chunks of at most `max_chars` Unicode scalar values.
///
/// Splits only on char boundaries. When a chunk would overflow, the last
/// whitespace character inside the allowed window (other than a leading
/// character) is used as the break point, including that whitespace at the
/// end of the emitted chunk; otherwise the chunk is hard-split at
/// `max_chars`. Concatenating the chunks always reproduces `text` exactly
/// and no chunk is empty. Empty input yields no chunks.
pub fn chunks(text: &str, max_chars: NonZeroUsize) -> Vec<&str> {
    let max = max_chars.get();
    let mut out = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let mut hard_split: Option<usize> = None;
        let mut last_break: Option<usize> = None;
        for (count, (index, ch)) in rest.char_indices().enumerate() {
            if count == max {
                hard_split = Some(index);
                break;
            }
            if index > 0 && ch.is_whitespace() {
                last_break = Some(index + ch.len_utf8());
            }
        }
        let Some(hard) = hard_split else {
            out.push(rest);
            break;
        };
        let split = last_break.unwrap_or(hard);
        let (chunk, remainder) = rest.split_at(split);
        out.push(chunk);
        rest = remainder;
    }
    out
}

/// Bounded TTL deduplication cache keyed by `(channel, msg_id)`.
///
/// Entries expire `ttl` after first insertion (duplicates do not refresh
/// the timestamp). When capacity is exceeded the oldest inserted entries
/// are evicted first. Stale queue entries left behind by expiry/reinsertion
/// are recognized by their insertion timestamp and never evict a newer
/// entry for the same key.
#[derive(Debug)]
struct DedupCache {
    entries: HashMap<(ChannelKind, String), Instant>,
    order: VecDeque<((ChannelKind, String), Instant)>,
    ttl: Duration,
    capacity: usize,
}

impl DedupCache {
    fn new(ttl: Duration, capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            ttl,
            capacity: capacity.max(1),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn expired(&self, inserted: Instant, now: Instant) -> bool {
        now >= inserted && now.duration_since(inserted) >= self.ttl
    }

    fn prune_expired(&mut self, now: Instant) {
        while let Some((_, inserted)) = self.order.front() {
            if !self.expired(*inserted, now) {
                break;
            }
            let (key, inserted) = self.order.pop_front().unwrap();
            if self.entries.get(&key) == Some(&inserted) {
                self.entries.remove(&key);
            }
        }
    }

    /// Record `key`; returns true if it was already seen and not expired.
    fn seen(&mut self, key: (ChannelKind, String), now: Instant) -> bool {
        self.prune_expired(now);
        if let Some(&inserted) = self.entries.get(&key) {
            if !self.expired(inserted, now) {
                return true;
            }
            self.entries.remove(&key);
        }
        self.entries.insert(key.clone(), now);
        self.order.push_back((key, now));
        while self.entries.len() > self.capacity {
            let Some((old_key, inserted)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&old_key) == Some(&inserted) {
                self.entries.remove(&old_key);
            }
        }
        false
    }
}

impl Default for DedupCache {
    fn default() -> Self {
        Self::new(DEDUP_TTL, DEDUP_CAPACITY)
    }
}

/// Owns deduplication, turn queues, command dispatch and reply delivery.
pub trait Router: Send {
    fn run(
        self: Box<Self>,
        inbound: mpsc::Receiver<InboundMessage>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>>;
}

#[derive(Clone)]
enum JobKind {
    Prompt(String, Vec<crate::types::InboundAttachment>),
    Model(Option<String>),
    NewSession,
}

#[derive(Clone)]
struct Job {
    peer_id: Option<String>,
    turn: TurnKey,
    chat: ChatKey,
    schedule: Option<Arc<scheduler::Status>>,
    kind: JobKind,
    /// Reply context template for outbound chunks (QQ `msg_seq` is
    /// overwritten per chunk during delivery).
    reply_base: ReplyContext,
    channel: Arc<dyn Channel>,
}

struct RouterShared {
    approvals: Arc<approvals::Pending>,
    statuses: Vec<Arc<scheduler::Status>>,
    config: Arc<Config>,
    workers: Arc<dyn WorkerPool>,
    channels: HashMap<ChannelKind, Arc<dyn Channel>>,
    queues: Mutex<HashMap<TurnKey, QueueHandle>>,
}

impl RouterShared {
    fn lock_queues(&self) -> MutexGuard<'_, HashMap<TurnKey, QueueHandle>> {
        self.queues.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn queue_snapshot(&self, key: &TurnKey) -> (bool, usize) {
        match self.lock_queues().get(key) {
            Some(handle) => handle.snapshot(),
            None => (false, 0),
        }
    }
}

enum EnqueueOutcome {
    Queued,
    Busy,
}

fn reply_base_for(message: &InboundMessage) -> ReplyContext {
    match message.chat.channel {
        ChannelKind::Weixin => ReplyContext::Weixin {
            context_token: match &message.reply_context {
                Some(ReplyContext::Weixin { context_token }) => context_token.clone(),
                _ => None,
            },
        },
        ChannelKind::Qqbot => ReplyContext::Qqbot {
            msg_id: match &message.reply_context {
                Some(ReplyContext::Qqbot { msg_id, .. }) => msg_id.clone(),
                _ => message.msg_id.clone(),
            },
            msg_seq: 1,
        },
    }
}

async fn deliver_text(
    channel: &Arc<dyn Channel>,
    chat: &crate::types::ChatKey,
    base: &ReplyContext,
    text: &str,
    shutdown: &CancellationToken,
) -> bool {
    deliver(channel, chat, base, text, vec![], shutdown).await
}

async fn deliver(
    channel: &Arc<dyn Channel>,
    chat: &ChatKey,
    base: &ReplyContext,
    text: &str,
    paths: Vec<crate::media::MediaPath>,
    shutdown: &CancellationToken,
) -> bool {
    enum Part<'a> {
        Text(&'a str),
        Media(crate::media::MediaPath),
    }
    let text = channel.format_text(text);
    let parts = chunks(&text, channel.max_chars())
        .into_iter()
        .map(Part::Text)
        .chain(paths.into_iter().map(Part::Media));
    for (index, part) in parts.enumerate() {
        if shutdown.is_cancelled() {
            return false;
        }
        let reply_context = match base {
            ReplyContext::Proactive => ReplyContext::Proactive,
            ReplyContext::Weixin { context_token } => ReplyContext::Weixin {
                context_token: context_token.clone(),
            },
            ReplyContext::Qqbot { msg_id, msg_seq } => ReplyContext::Qqbot {
                msg_id: msg_id.clone(),
                msg_seq: msg_seq.saturating_add(u32::try_from(index).unwrap_or(u32::MAX)),
            },
        };
        let send = match part {
            Part::Text(chunk) => channel.send_chunk(OutboundMessage {
                chat: chat.clone(),
                text: chunk.to_string(),
                reply_context,
            }),
            Part::Media(path) => channel.send_media(chat.clone(), reply_context, path),
        };
        let result = tokio::select! {
            biased;
            _ = shutdown.cancelled() => None,
            result = send => Some(result),
        };
        let Some(result) = result else {
            return false;
        };
        if let Err(error) = result {
            tracing::warn!(
                channel = ?channel.kind(),
                chat_id = %chat.chat_id,
                error = %error,
                "failed to deliver reply; dropping remaining chunks"
            );
            return false;
        }
    }
    true
}

async fn typing(job: &Job, active: bool) {
    if job.schedule.is_some() {
        return;
    }
    let send = job
        .channel
        .send_typing(&job.chat, Some(&job.reply_base), active);
    if tokio::time::timeout(Duration::from_secs(2), send)
        .await
        .is_err()
    {
        tracing::debug!(active, "typing indicator timed out");
    }
}

async fn execute_job(
    shared: &Arc<RouterShared>,
    job: Job,
    shutdown: &CancellationToken,
) -> &'static str {
    let channel = Arc::clone(&job.channel);
    let chat = job.chat.clone();
    let mut base = job.reply_base.clone();
    let Some(worker) = shared.workers.worker(&job.turn.agent) else {
        deliver_text(
            &channel,
            &chat,
            &base,
            &format!("error: agent `{}` unavailable", job.turn.agent),
            shutdown,
        )
        .await;
        return "unavailable";
    };

    match job.kind {
        JobKind::Prompt(ref text, ref attachments) => {
            let Some(agent) = shared
                .config
                .agents
                .iter()
                .find(|a| a.name == job.turn.agent)
            else {
                return "unavailable";
            };
            let mut prompt = text.clone();
            for attachment in attachments {
                let result = tokio::select! {
                    _ = shutdown.cancelled() => return "cancelled",
                    result = attachment.save(&agent.home_dir) => result,
                };
                if !prompt.is_empty() {
                    prompt.push('\n');
                }
                match result {
                    Ok(path) => {
                        let mime = attachment
                            .content_type
                            .as_deref()
                            .unwrap_or("application/octet-stream");
                        prompt.push_str(&format!(
                            "[Attachment saved: {} ({})]",
                            path.display(),
                            mime.escape_default()
                        ));
                    }
                    Err(_) => prompt.push_str("[Attachment could not be saved]"),
                }
            }
            // Start typing first, but a slow IM endpoint must not delay
            // registering the prompt for /stop.
            let sequence = Arc::new(AtomicUsize::new(0));
            let approval = approvals::callback(shared, &job, sequence.clone(), shutdown);
            let turn = async {
                tokio::join!(biased; typing(&job,true), async {
                    worker.prompt_with_approval(job.chat.clone(), prompt,approval).await
                })
                .1
            };
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => None,
                result = turn => Some(result),
            };
            typing(&job, false).await;
            if let ReplyContext::Qqbot { msg_seq, .. } = &mut base {
                *msg_seq += sequence.load(Ordering::SeqCst) as u32;
            }
            let Some(result) = result else {
                return "cancelled";
            };
            match result {
                Ok(TurnResult::Completed(reply)) => {
                    let (text, paths) = crate::media::extract(&reply, &agent.home_dir);
                    if !deliver(&channel, &chat, &base, &text, paths, shutdown).await {
                        if let Some(peer) = job.peer_id {
                            outbox::record(
                                &shared.config.state_dir,
                                job.turn.agent,
                                chat,
                                peer,
                                &text,
                                &reply,
                            )
                            .await;
                        }
                        return "delivery failed";
                    }
                }
                Ok(TurnResult::Cancelled) => {
                    // The `/stop` acknowledgement is the response for a
                    // cancelled turn; queued jobs proceed normally.
                    return "cancelled";
                }
                Err(error) => {
                    if job.schedule.is_none() {
                        deliver_text(&channel, &chat, &base, &format!("error: {error}"), shutdown)
                            .await;
                    } else {
                        tracing::warn!(%error, "scheduled prompt failed");
                    }
                    return "failed";
                }
            }
        }
        JobKind::Model(id) => {
            let result = tokio::select! {
                _ = shutdown.cancelled() => return "cancelled",
                result = worker.model(job.turn.chat, id.clone()) => result,
            };
            let text = match result {
                Ok(info) if id.is_some() => format!("model set to {}", info.current),
                Ok(info) => format!(
                    "current model: {}\navailable: {}",
                    info.current,
                    info.choices.join(", ")
                ),
                Err(error) => format!("error: {error:#}"),
            };
            deliver_text(&channel, &chat, &base, &text, shutdown).await;
        }
        JobKind::NewSession => {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => None,
                result = worker.new_session(job.turn.chat) => Some(result),
            };
            let Some(result) = result else {
                return "cancelled";
            };
            let text = match result {
                Ok(session_id) => format!("new session started: {session_id}"),
                Err(error) => format!("error: failed to start new session: {error}"),
            };
            deliver_text(&channel, &chat, &base, &text, shutdown).await;
        }
    }
    "ok"
}

fn channel_allows(config: &Config, kind: ChannelKind, peer_id: &str) -> bool {
    let allow_from = match kind {
        ChannelKind::Weixin => &config.channels.weixin.allow_from,
        ChannelKind::Qqbot => &config.channels.qqbot.allow_from,
    };
    match allow_from {
        None => true,
        Some(entries) => entries.iter().any(|entry| entry == peer_id),
    }
}

fn phase_name(phase: WorkerPhase) -> &'static str {
    match phase {
        WorkerPhase::Starting => "starting",
        WorkerPhase::Ready => "ready",
        WorkerPhase::Backoff => "backoff",
        WorkerPhase::Stopping => "stopping",
    }
}

fn status_text(shared: &RouterShared, turn: &TurnKey) -> String {
    let (queue_active, waiting) = shared.queue_snapshot(turn);
    let (phase, pid, uptime, session, prompting) = match shared.workers.worker(&turn.agent) {
        Some(worker) => {
            let status = worker.status(&turn.chat);
            let pid = status
                .pid
                .map(|pid| pid.to_string())
                .unwrap_or_else(|| "-".to_string());
            let uptime = status
                .uptime
                .map(|uptime| format!("{uptime:?}"))
                .unwrap_or_else(|| "-".to_string());
            let session = status
                .session_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "-".to_string());
            (
                phase_name(status.phase),
                pid,
                uptime,
                session,
                status.prompting,
            )
        }
        None => (
            "unavailable",
            "-".to_string(),
            "-".to_string(),
            "-".to_string(),
            false,
        ),
    };
    let active = queue_active || prompting;
    format!(
        "agent: {}\nphase: {phase}\npid: {pid}\nuptime: {uptime}\nsession: {session}\nactive: {active}\nwaiting: {waiting}",
        turn.agent
    )
}

async fn handle_stop(
    shared: &Arc<RouterShared>,
    channel: &Arc<dyn Channel>,
    turn: &TurnKey,
    chat: &ChatKey,
    base: &ReplyContext,
    shutdown: &CancellationToken,
) {
    let text: Option<String> = match shared.workers.worker(&turn.agent) {
        None => Some(format!("error: agent `{}` unavailable", turn.agent)),
        Some(worker) => {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => None,
                result = worker.cancel(turn.chat.clone()) => Some(result),
            };
            result.map(|result| match result {
                Ok(true) => "cancelled current turn".to_string(),
                Ok(false) => "nothing to cancel".to_string(),
                Err(error) => format!("error: failed to cancel turn: {error}"),
            })
        }
    };
    if let Some(text) = text {
        deliver_text(channel, chat, base, &text, shutdown).await;
    }
}

fn enqueue_schedule(
    shared: &Arc<RouterShared>,
    joinset: &mut JoinSet<()>,
    shutdown: &CancellationToken,
    index: usize,
) {
    let schedule = &shared.config.schedules[index];
    let status = &shared.statuses[index];
    let Some(channel) = shared.channels.get(&schedule.deliver.channel) else {
        status.finish("channel disabled");
        return;
    };
    let job = Job {
        peer_id: None,
        turn: turn_key(&shared.config, &schedule.agent, &schedule.deliver),
        chat: schedule.deliver.clone(),
        schedule: Some(status.clone()),
        kind: JobKind::Prompt(schedule.prompt.clone(), vec![]),
        reply_base: ReplyContext::Proactive,
        channel: Arc::clone(&channel),
    };
    if matches!(
        enqueue(shared, joinset, job, shutdown),
        EnqueueOutcome::Busy
    ) {
        status.finish("busy");
    }
}

async fn handle_message(
    shared: &Arc<RouterShared>,
    reminders: &mpsc::Sender<reminders::Request>,
    joinset: &mut JoinSet<()>,
    dedup: &mut DedupCache,
    shutdown: &CancellationToken,
    message: InboundMessage,
) {
    let Some(channel) = shared.channels.get(&message.chat.channel).cloned() else {
        tracing::debug!(
            channel = ?message.chat.channel,
            "dropping message for channel not present in router"
        );
        return;
    };
    if message.text.trim().is_empty() && message.attachments.is_empty() {
        return;
    }
    if !channel_allows(&shared.config, message.chat.channel, &message.peer_id) {
        tracing::debug!(
            channel = ?message.chat.channel,
            "dropping message from peer not on the channel allowlist"
        );
        return;
    }
    if dedup.seen(
        (message.chat.channel, message.msg_id.clone()),
        Instant::now(),
    ) {
        tracing::debug!(
            channel = ?message.chat.channel,
            "dropping duplicate inbound message"
        );
        return;
    }

    if approvals::handle(shared, &message) {
        return;
    }
    let turn = match route(&shared.config, &message) {
        Ok(Some(turn)) => turn,
        Ok(None) => {
            tracing::debug!(
                channel = ?message.chat.channel,
                "dropping unmatched inbound message"
            );
            return;
        }
        Err(error) => {
            tracing::warn!(error = %error, "dropping message that failed to route");
            return;
        }
    };

    let base = reply_base_for(&message);
    let command = if message.attachments.is_empty() {
        parse_command(&message.text)
    } else {
        None
    };
    if let Some(request) = recall::request(&shared.config, &message) {
        match request.and_then(|query| recall::start(&shared.config, &turn.agent, query)) {
            Err(text) => {
                deliver_text(&channel, &message.chat, &base, text, shutdown).await;
            }
            Ok(scan) => {
                let shutdown = shutdown.clone();
                let chat = message.chat;
                joinset.spawn(async move {
                    let reply = tokio::select! {
                        _ = shutdown.cancelled() => return,
                        result = scan => result.unwrap_or_else(|_| "本地检索失败。".into()),
                    };
                    deliver_text(&channel, &chat, &base, &reply, &shutdown).await;
                });
            }
        }
        return;
    }
    if message.attachments.is_empty() && reminders::matches(&message.text) {
        let request = reminders::Request {
            message,
            agent: turn.agent,
        };
        if let Err(err) = reminders.try_send(request) {
            let request = err.into_inner();
            deliver_text(
                &channel,
                &request.message.chat,
                &base,
                "提醒暂不可用，请稍后再试。",
                shutdown,
            )
            .await;
        }
        return;
    }
    if outbox::handle(
        &shared.config.state_dir,
        &turn.agent,
        &message,
        &channel,
        &base,
        shutdown,
    )
    .await
    {
        return;
    }
    if let Some(text) = queue::command(shared, &turn, &message) {
        deliver_text(&channel, &message.chat, &base, &text, shutdown).await;
        return;
    }
    let kind = match command {
        // Local commands bypass the FIFO while a turn is in flight.
        Some(SlashCommand::Help) => {
            deliver_text(&channel, &message.chat, &base, HELP, shutdown).await;
            return;
        }
        Some(SlashCommand::Whoami) => {
            // Shared sessions use a synthetic group key, never the sender's identity.
            let text = match message.chat.chat_type {
                crate::types::ChatType::Dm => message.peer_id.as_str(),
                crate::types::ChatType::Group => "请私聊发送 /whoami 查看自己的 ID。",
            };
            deliver_text(&channel, &message.chat, &base, text, shutdown).await;
            return;
        }
        Some(SlashCommand::Stop) => {
            handle_stop(shared, &channel, &turn, &message.chat, &base, shutdown).await;
            return;
        }
        Some(SlashCommand::Status) => {
            let text = status_text(shared, &turn);
            deliver_text(&channel, &message.chat, &base, &text, shutdown).await;
            return;
        }
        Some(SlashCommand::Jobs) => {
            let lines: Vec<_> = shared
                .config
                .schedules
                .iter()
                .zip(&shared.statuses)
                .map(|(job, status)| format!("{} ({}): {}", job.name, job.agent, status.describe()))
                .collect();
            let text = if lines.is_empty() {
                "no scheduled jobs".into()
            } else {
                lines.join("\n")
            };
            deliver_text(&channel, &message.chat, &base, &text, shutdown).await;
            return;
        }
        // Model changes and /new are FIFO barriers.
        Some(SlashCommand::New) => JobKind::NewSession,
        Some(SlashCommand::Model(id)) => JobKind::Model(id),
        None => JobKind::Prompt(message.text, message.attachments),
    };
    let job = Job {
        peer_id: Some(message.peer_id),
        turn: turn.clone(),
        chat: message.chat.clone(),
        schedule: None,
        kind,
        reply_base: base.clone(),
        channel: channel.clone(),
    };
    if matches!(
        enqueue(shared, joinset, job, shutdown),
        EnqueueOutcome::Busy
    ) {
        let text = format!(
            "busy: queue full for agent `{}`; message dropped, please retry later",
            turn.agent
        );
        deliver_text(&channel, &message.chat, &base, &text, shutdown).await;
    }
}

struct RouterImpl {
    shared: Arc<RouterShared>,
}

impl Router for RouterImpl {
    fn run(
        self: Box<Self>,
        mut inbound: mpsc::Receiver<InboundMessage>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            let shared = Arc::clone(&self.shared);
            let mut joinset: JoinSet<()> = JoinSet::new();
            let mut dedup = DedupCache::default();
            // Queue tasks observe this child token: it follows the caller's
            // shutdown token, and is also cancelled when the inbound channel
            // closes, so joining queue tasks below cannot hang on a prompt
            // that is still blocked.
            let internal_shutdown = shutdown.child_token();
            let (reminders, requests) = mpsc::channel(32);
            joinset.spawn(reminders::run(
                shared.clone(),
                requests,
                internal_shutdown.clone(),
            ));
            let mut due = scheduler::start(
                &shared.config,
                &shared.statuses,
                &mut joinset,
                &internal_shutdown,
            )?;
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    Some(joined) = joinset.join_next(), if !joinset.is_empty() => {
                        if let Err(error) = joined {
                            tracing::warn!(%error, "router queue task failed");
                        }
                    }
                    Some(index) = due.recv() => enqueue_schedule(&shared, &mut joinset, &internal_shutdown, index),
                    maybe = inbound.recv() => {
                        let Some(message) = maybe else {
                            break;
                        };
                        handle_message(
                            &shared,
                            &reminders,
                            &mut joinset,
                            &mut dedup,
                            &internal_shutdown,
                            message,
                        )
                        .await;
                    }
                }
            }
            internal_shutdown.cancel();

            // Stop accepting new jobs, then join every per-key queue task.
            // Active prompts observe the shutdown token through their
            // `select!`; clearing the map discards all waiting jobs.
            {
                let mut queues = shared.lock_queues();
                queues.clear();
            }
            while let Some(joined) = joinset.join_next().await {
                match joined {
                    Err(error) if !error.is_cancelled() => {
                        tracing::warn!(error = %error, "router queue task failed");
                    }
                    _ => {}
                }
            }
            Ok(())
        })
    }
}

pub fn build(
    config: Arc<Config>,
    workers: Arc<dyn WorkerPool>,
    channels: Vec<Arc<dyn Channel>>,
) -> Result<Box<dyn Router>> {
    let mut channel_map: HashMap<ChannelKind, Arc<dyn Channel>> = HashMap::new();
    for channel in channels {
        let kind = channel.kind();
        if channel_map.insert(kind, channel).is_some() {
            bail!("duplicate channel implementation for kind {kind:?}");
        }
    }
    Ok(Box::new(RouterImpl {
        shared: Arc::new(RouterShared {
            approvals: Arc::default(),
            statuses: config.schedules.iter().map(|_| Arc::default()).collect(),
            config,
            workers,
            channels: channel_map,
            queues: Mutex::new(HashMap::new()),
        }),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acp::{ResidentWorker, WorkerStatus};
    use crate::config::{AgentConfig, Channels};
    use crate::types::ChatType;
    use agent_client_protocol::schema::v1::SessionId;
    use anyhow::anyhow;
    use std::collections::HashSet;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    // ---- local recall -----------------------------------------------------

    #[tokio::test]
    async fn recall_fails_closed_and_never_queues_bad_arguments() {
        let kind = ChannelKind::Weixin;
        let home = tempfile::tempdir().unwrap();
        for (owners, second) in [
            (None, false),
            (Some(vec!["me".into(), "other".into()]), false),
            (Some(vec!["me".into()]), true),
            (Some(vec!["me".into()]), false),
        ] {
            let mut config = router_config();
            config.agents[0].home_dir = home.path().into();
            config.channels.weixin.enabled = true;
            config.channels.qqbot.enabled = second;
            let single = !second && owners.as_ref().is_some_and(|ids| ids.len() == 1);
            config.channels.weixin.allow_from = owners;
            let channel = FakeChannel::new(kind, 2000);
            let worker = FakeWorker::new(false);
            let (tx, token, handle) =
                spawn_router(config, pool_with(&worker), vec![channel.clone()]);
            let long = format!("/recall {}", "长".repeat(65));
            let third = if single {
                long.as_str()
            } else {
                "/recall secret"
            };
            for (id, text) in [
                ("1", "/recall"),
                ("2", "/recall a\nb"),
                ("3", third),
                ("4", "/status"),
            ] {
                tx.send(dm(kind, "me", id, text)).await.unwrap();
            }
            wait_until(|| channel.any_text_containing("waiting:")).await;
            let replies = channel.texts();
            assert_eq!(replies.len(), 4);
            for reply in &replies[..3] {
                assert!(reply.contains(if single { "用法" } else { "单主人" }));
            }
            assert!(worker.started_texts().is_empty());
            finish_router(token, handle).await;
        }
    }

    #[tokio::test]
    async fn recall_shared_busy_uses_routed_home_and_original_sender() {
        let home = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        for (dir, value) in [(&home, "本人的计划"), (&other, "其他人的计划")] {
            std::fs::create_dir(dir.path().join("memory")).unwrap();
            std::fs::write(dir.path().join("memory/index.md"), value).unwrap();
        }
        let mut config = router_config();
        config.agents[0].home_dir = home.path().into();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        config.agents[0].routes.push(make_route(None, Some("me")));
        let mut fallback = agent("fallback", vec![]);
        fallback.home_dir = other.path().into();
        config.agents.insert(0, fallback);
        config.default_agent = Some("fallback".into());
        config.channels.weixin.enabled = true;
        config.channels.weixin.allow_from = Some(vec!["me".into()]);
        let kind = ChannelKind::Weixin;
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(kind, 2000);
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "me", "0", "block")).await.unwrap();
        wait_until(|| worker.started_texts() == ["block"]).await;
        let query = "/recall 计划";
        for msg in [
            inbound(kind, ChatType::Group, "group", "me", "1", query),
            dm(kind, "other", "2", query),
            dm(kind, "me", "2", query),
            dm(kind, "me", "2", query),
            dm(kind, "me", "3", "/status"),
        ] {
            tx.send(msg).await.unwrap();
        }
        wait_until(|| channel.any_text_containing("waiting:")).await;
        assert!(channel.any_text_containing("waiting: 0"));
        wait_until(|| channel.texts().len() >= 3).await;
        assert_eq!(channel.texts().len(), 3);
        assert_eq!(channel.texts_for_chat("group"), ["请私聊使用 /recall。"]);
        assert!(
            channel
                .texts_for_chat("me")
                .iter()
                .any(|s| s.contains("本人的计划"))
        );
        assert!(!channel.any_text_containing("其他人"));
        worker.gate.notify_one();
        finish_router(token, handle).await;
    }

    // ---- pure helpers -----------------------------------------------------

    fn chat(kind: ChannelKind, chat_type: ChatType, chat_id: &str) -> crate::types::ChatKey {
        crate::types::ChatKey {
            channel: kind,
            chat_type,
            chat_id: chat_id.to_string(),
        }
    }

    fn inbound(
        kind: ChannelKind,
        chat_type: ChatType,
        chat_id: &str,
        peer_id: &str,
        msg_id: &str,
        text: &str,
    ) -> InboundMessage {
        InboundMessage {
            attachments: vec![],
            chat: chat(kind, chat_type, chat_id),
            peer_id: peer_id.to_string(),
            msg_id: msg_id.to_string(),
            text: text.to_string(),
            reply_context: None,
        }
    }

    fn agent(name: &str, routes: Vec<crate::config::Route>) -> AgentConfig {
        AgentConfig {
            session_scope: Default::default(),
            name: name.to_string(),
            home_dir: PathBuf::from("/tmp"),
            command: vec!["true".to_string()],
            env: Default::default(),
            model: None,
            permission_mode: Default::default(),
            routes,
        }
    }

    fn make_route(chat_id: Option<&str>, peer_id: Option<&str>) -> crate::config::Route {
        crate::config::Route {
            channel: ChannelKind::Weixin,
            chat_id: chat_id.map(str::to_string),
            peer_id: peer_id.map(str::to_string),
        }
    }

    fn precedence_config() -> Config {
        let mut config = Config {
            schedules: vec![],
            log_level: "info".into(),
            state_dir: PathBuf::from("state"),
            default_agent: Some("global".into()),
            agents: vec![
                agent("by-chat", vec![make_route(Some("grp-1"), None)]),
                agent("by-peer", vec![make_route(None, Some("peer-1"))]),
                agent("chan-default", vec![]),
                agent("global", vec![]),
            ],
            channels: Channels::default(),
        };
        config.channels.weixin.default_agent = Some("chan-default".into());
        config
    }

    #[test]
    fn route_precedence_chat_then_peer_then_channel_then_global() {
        let config = precedence_config();

        let msg = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "grp-1",
            "peer-1",
            "m1",
            "hi",
        );
        assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "by-chat");

        let msg = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "other-grp",
            "peer-1",
            "m2",
            "hi",
        );
        assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "by-peer");

        let msg = inbound(
            ChannelKind::Weixin,
            ChatType::Dm,
            "someone",
            "someone",
            "m3",
            "hi",
        );
        assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "chan-default");

        // QQ has no channel default here, so the global default applies.
        let msg = inbound(
            ChannelKind::Qqbot,
            ChatType::Dm,
            "someone",
            "someone",
            "m4",
            "hi",
        );
        assert_eq!(route(&config, &msg).unwrap().unwrap().agent, "global");
    }

    #[test]
    fn route_unmatched_returns_none_and_groups_share_a_turn_key() {
        let mut config = precedence_config();
        config.default_agent = None;
        config.channels.weixin.default_agent = None;

        let msg = inbound(
            ChannelKind::Qqbot,
            ChatType::Dm,
            "nobody",
            "nobody",
            "m1",
            "hi",
        );
        assert!(route(&config, &msg).unwrap().is_none());

        // Two different senders in the same group share one TurnKey.
        let config = precedence_config();
        let alice = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "grp-1",
            "alice",
            "m5",
            "hi",
        );
        let bob = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "grp-1",
            "bob",
            "m6",
            "hi",
        );
        assert_eq!(
            route(&config, &alice).unwrap(),
            route(&config, &bob).unwrap()
        );
    }

    #[test]
    fn parse_command_matches_exact_trimmed_commands_only() {
        assert_eq!(parse_command("/new"), Some(SlashCommand::New));
        assert_eq!(parse_command("  /new  "), Some(SlashCommand::New));
        assert_eq!(parse_command("\n/stop\t"), Some(SlashCommand::Stop));
        assert_eq!(parse_command("/status"), Some(SlashCommand::Status));
        assert_eq!(parse_command("/jobs"), Some(SlashCommand::Jobs));
        assert_eq!(parse_command("/model "), Some(SlashCommand::Model(None)));
        assert_eq!(
            parse_command("/model\tprovider/model "),
            Some(SlashCommand::Model(Some("provider/model".into())))
        );
        assert_eq!(parse_command("/models"), None);
        assert_eq!(parse_command("/NEW"), None);
        assert_eq!(parse_command("/new please"), None);
        assert_eq!(parse_command("/status quo"), None);
        assert_eq!(parse_command("say /new"), None);
        assert_eq!(parse_command(""), None);
        assert_eq!(parse_command("/hello"), None);
    }

    fn assert_lossless(text: &str, max: usize) {
        let max_chars = NonZeroUsize::new(max).unwrap();
        let parts = chunks(text, max_chars);
        assert_eq!(parts.concat(), text, "lossless for max={max}");
        for part in &parts {
            assert!(!part.is_empty());
            assert!(part.chars().count() <= max, "chunk {part:?} over max={max}");
        }
        if text.is_empty() {
            assert!(parts.is_empty());
        }
    }

    #[test]
    fn chunks_empty_short_and_exact() {
        assert!(chunks("", NonZeroUsize::new(5).unwrap()).is_empty());
        assert_eq!(
            chunks("hello", NonZeroUsize::new(5).unwrap()),
            vec!["hello"]
        );
        assert_eq!(
            chunks("hello world", NonZeroUsize::new(11).unwrap()),
            vec!["hello world"]
        );
    }

    #[test]
    fn chunks_hard_splits_long_words_on_char_boundaries() {
        assert_eq!(
            chunks("abcdefghij", NonZeroUsize::new(3).unwrap()),
            vec!["abc", "def", "ghi", "j"]
        );
        // Multi-byte scalars are never split and count as one char each.
        assert_eq!(
            chunks("héllo🌍x", NonZeroUsize::new(3).unwrap()),
            vec!["hél", "lo🌍", "x"]
        );
        assert_eq!(
            chunks("🌍🌍🌍🌍", NonZeroUsize::new(2).unwrap()),
            vec!["🌍🌍", "🌍🌍"]
        );
    }

    #[test]
    fn chunks_prefers_whitespace_and_is_lossless() {
        assert_eq!(
            chunks("hello world again", NonZeroUsize::new(11).unwrap()),
            vec!["hello ", "world again"]
        );
        assert_eq!(
            chunks("one two three four", NonZeroUsize::new(8).unwrap()),
            vec!["one two ", "three ", "four"]
        );
        for text in [
            "hello world foo bar baz",
            "one\ntwo\tthree  four",
            "  leading spaces and words after",
            "trailing spaces   ",
            "nospaceatallinthislongword",
            "héllo 🌍 wörld ünïcode text here",
            "a b c d e f g h i j k l m",
        ] {
            for max in [1usize, 2, 3, 5, 8, 13, 2000] {
                assert_lossless(text, max);
            }
        }
    }

    #[test]
    fn dedup_cache_detects_duplicates_per_channel() {
        let mut cache = DedupCache::new(Duration::from_secs(60), 16);
        let now = Instant::now();
        let key = (ChannelKind::Weixin, "m1".to_string());
        assert!(!cache.seen(key.clone(), now));
        assert!(cache.seen(key.clone(), now + Duration::from_secs(1)));
        // The same msg_id on the other channel is independent.
        assert!(!cache.seen((ChannelKind::Qqbot, "m1".to_string()), now));
        assert!(cache.seen((ChannelKind::Qqbot, "m1".to_string()), now));
    }

    #[test]
    fn dedup_cache_expires_after_ttl() {
        let ttl = Duration::from_secs(60);
        let mut cache = DedupCache::new(ttl, 16);
        let t0 = Instant::now();
        let key = (ChannelKind::Weixin, "m1".to_string());
        assert!(!cache.seen(key.clone(), t0));
        assert!(cache.seen(key.clone(), t0 + ttl - Duration::from_nanos(1)));
        // At (and after) the TTL the id may be reused.
        assert!(!cache.seen(key.clone(), t0 + ttl));
        // The reinsertion starts a fresh TTL window.
        assert!(cache.seen(key.clone(), t0 + ttl + Duration::from_secs(1)));
    }

    #[test]
    fn dedup_cache_evicts_oldest_first_at_capacity() {
        let mut cache = DedupCache::new(Duration::from_secs(600), 3);
        let now = Instant::now();
        let key = |id: &str| (ChannelKind::Weixin, id.to_string());
        assert!(!cache.seen(key("a"), now));
        assert!(!cache.seen(key("b"), now));
        assert!(!cache.seen(key("c"), now));
        assert!(cache.seen(key("a"), now));
        assert_eq!(cache.len(), 3);

        // Inserting a fourth evicts the oldest ("a").
        assert!(!cache.seen(key("d"), now));
        assert_eq!(cache.len(), 3);
        assert!(cache.seen(key("c"), now));
        assert!(cache.seen(key("d"), now));
        // "a" was evicted, so it counts as new (and now evicts "b").
        assert!(!cache.seen(key("a"), now));
        assert!(!cache.seen(key("b"), now));
    }

    #[test]
    fn dedup_cache_defaults_match_spec() {
        assert_eq!(DEDUP_TTL, Duration::from_secs(600));
        assert_eq!(DEDUP_CAPACITY, 4096);
        let mut cache = DedupCache::default();
        let now = Instant::now();
        for i in 0..DEDUP_CAPACITY {
            assert!(!cache.seen((ChannelKind::Weixin, format!("m{i}")), now));
        }
        assert_eq!(cache.len(), DEDUP_CAPACITY);
        assert!(cache.seen((ChannelKind::Weixin, "m0".to_string()), now));
        assert!(!cache.seen((ChannelKind::Weixin, "overflow".to_string()), now));
        assert_eq!(cache.len(), DEDUP_CAPACITY);
        assert!(!cache.seen((ChannelKind::Weixin, "m0".to_string()), now));
    }

    // ---- fakes ------------------------------------------------------------

    struct FakeWorker {
        started: Mutex<Vec<(String, String)>>,
        prompting: Mutex<HashSet<crate::types::ChatKey>>,
        cancelled: Mutex<HashSet<crate::types::ChatKey>>,
        gate: Arc<Notify>,
        new_calls: AtomicUsize,
        fail_new: bool,
    }

    impl FakeWorker {
        fn new(fail_new: bool) -> Arc<Self> {
            Arc::new(Self {
                started: Mutex::new(Vec::new()),
                prompting: Mutex::new(HashSet::new()),
                cancelled: Mutex::new(HashSet::new()),
                gate: Arc::new(Notify::new()),
                new_calls: AtomicUsize::new(0),
                fail_new,
            })
        }

        fn started_texts(&self) -> Vec<String> {
            self.started
                .lock()
                .unwrap()
                .iter()
                .map(|(_, text)| text.clone())
                .collect()
        }
    }

    impl ResidentWorker for FakeWorker {
        fn prompt(
            &self,
            chat: crate::types::ChatKey,
            text: String,
        ) -> BoxFuture<'_, Result<TurnResult>> {
            Box::pin(async move {
                self.started
                    .lock()
                    .unwrap()
                    .push((chat.chat_id.clone(), text.clone()));
                if text == "boom" {
                    return Err(anyhow!("worker exploded"));
                }
                self.prompting.lock().unwrap().insert(chat.clone());
                if text.starts_with("block") {
                    self.gate.notified().await;
                    self.prompting.lock().unwrap().remove(&chat);
                    if self.cancelled.lock().unwrap().remove(&chat) {
                        return Ok(TurnResult::Cancelled);
                    }
                    return Ok(TurnResult::Completed(format!("echo:{text}")));
                }
                self.prompting.lock().unwrap().remove(&chat);
                if text == "long-text" {
                    return Ok(TurnResult::Completed("**1234567890ABCDEF**".into()));
                }
                if let Some(path) = text
                    .strip_prefix("[Attachment saved: ")
                    .and_then(|s| s.strip_suffix(" (image/png)]"))
                {
                    return Ok(TurnResult::Completed(format!("received\nMEDIA:{path}")));
                }
                Ok(TurnResult::Completed(format!("echo:{text}")))
            })
        }

        fn new_session(&self, _chat: crate::types::ChatKey) -> BoxFuture<'_, Result<SessionId>> {
            Box::pin(async move {
                let n = self.new_calls.fetch_add(1, Ordering::SeqCst) + 1;
                if self.fail_new {
                    return Err(anyhow!("cannot create session"));
                }
                Ok(SessionId::new(format!("sess-{n}")))
            })
        }

        fn cancel(&self, chat: crate::types::ChatKey) -> BoxFuture<'_, Result<bool>> {
            Box::pin(async move {
                let was_prompting = self.prompting.lock().unwrap().contains(&chat);
                if was_prompting {
                    self.cancelled.lock().unwrap().insert(chat);
                    self.gate.notify_one();
                }
                Ok(was_prompting)
            })
        }

        fn status(&self, chat: &crate::types::ChatKey) -> WorkerStatus {
            WorkerStatus {
                phase: WorkerPhase::Ready,
                pid: Some(4242),
                uptime: Some(Duration::from_secs(7)),
                session_id: Some(SessionId::new("sess-live")),
                prompting: self.prompting.lock().unwrap().contains(chat),
            }
        }
    }

    struct FakePool {
        map: HashMap<String, Arc<dyn ResidentWorker>>,
    }

    impl WorkerPool for FakePool {
        fn worker(&self, agent: &str) -> Option<Arc<dyn ResidentWorker>> {
            self.map.get(agent).cloned()
        }

        fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move { Ok(()) })
        }
    }

    struct FakeChannel {
        media: Mutex<Vec<(PathBuf, ReplyContext)>>,
        typing: Mutex<Vec<bool>>,
        kind: ChannelKind,
        max: NonZeroUsize,
        sent: Mutex<Vec<OutboundMessage>>,
        attempts: AtomicUsize,
        fail_at: AtomicUsize,
        fail_remaining: Mutex<usize>,
    }

    impl FakeChannel {
        fn new(kind: ChannelKind, max: usize) -> Arc<Self> {
            Arc::new(Self {
                media: Default::default(),
                typing: Default::default(),
                kind,
                max: NonZeroUsize::new(max).unwrap(),
                sent: Mutex::new(Vec::new()),
                attempts: AtomicUsize::new(0),
                fail_at: AtomicUsize::new(0),
                fail_remaining: Mutex::new(0),
            })
        }

        fn texts(&self) -> Vec<String> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .map(|m| m.text.clone())
                .collect()
        }

        fn texts_for_chat(&self, chat_id: &str) -> Vec<String> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|m| m.chat.chat_id == chat_id)
                .map(|m| m.text.clone())
                .collect()
        }

        fn any_text_containing(&self, needle: &str) -> bool {
            self.texts().iter().any(|text| text.contains(needle))
        }

        fn set_fail_remaining(&self, count: usize) {
            *self.fail_remaining.lock().unwrap() = count;
        }
    }

    impl Channel for FakeChannel {
        fn strip_markdown(&self) -> bool {
            true
        }

        fn send_media(
            &self,
            _: ChatKey,
            context: ReplyContext,
            path: crate::media::MediaPath,
        ) -> BoxFuture<'_, Result<()>> {
            self.media.lock().unwrap().push((path.path, context));
            Box::pin(async { Ok(()) })
        }
        fn send_typing<'a>(
            &'a self,
            _chat: &'a ChatKey,
            _base: Option<&'a ReplyContext>,
            active: bool,
        ) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                self.typing.lock().unwrap().push(active);
            })
        }

        fn kind(&self) -> ChannelKind {
            self.kind
        }

        fn max_chars(&self) -> NonZeroUsize {
            self.max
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
                let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt == self.fail_at.load(Ordering::SeqCst) {
                    return Err(anyhow!("chunk failed"));
                }
                {
                    let mut remaining = self.fail_remaining.lock().unwrap();
                    if *remaining > 0 {
                        *remaining -= 1;
                        return Err(anyhow!("channel unavailable"));
                    }
                }
                self.sent.lock().unwrap().push(message);
                Ok(())
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn permission_ask_timeout_and_failed_delivery() {
        let channel = FakeChannel::new(ChannelKind::Weixin, 4000);
        let pending = Arc::new(approvals::Pending::default());
        let request = approvals::Request {
            pending: pending.clone(),
            channel: channel.clone(),
            chat: chat(ChannelKind::Weixin, ChatType::Dm, "original"),
            peer: "alice".into(),
            base: ReplyContext::Weixin {
                context_token: None,
            },
            sequence: Arc::default(),
            shutdown: CancellationToken::new(),
        };
        channel.set_fail_remaining(1);
        let start = tokio::time::Instant::now();
        assert!(!request.ask("read").await);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(!request.ask("read").await);
        assert_eq!(start.elapsed(), Duration::from_secs(60));
        assert!(pending.lock().unwrap().is_empty());
        assert_eq!(channel.texts().len(), 1);
    }

    fn router_config() -> Config {
        Config {
            schedules: vec![],
            log_level: "info".into(),
            state_dir: PathBuf::from("state"),
            default_agent: Some("a1".into()),
            agents: vec![agent("a1", vec![])],
            channels: Channels::default(),
        }
    }

    fn pool_with(worker: &Arc<FakeWorker>) -> HashMap<String, Arc<dyn ResidentWorker>> {
        let mut map: HashMap<String, Arc<dyn ResidentWorker>> = HashMap::new();
        map.insert("a1".into(), Arc::clone(worker) as Arc<dyn ResidentWorker>);
        map
    }

    fn spawn_router(
        mut config: Config,
        workers: HashMap<String, Arc<dyn ResidentWorker>>,
        channels: Vec<Arc<FakeChannel>>,
    ) -> (
        mpsc::Sender<InboundMessage>,
        CancellationToken,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let pool: Arc<dyn WorkerPool> = Arc::new(FakePool { map: workers });
        let chans: Vec<Arc<dyn Channel>> = channels
            .into_iter()
            .map(|channel| channel as Arc<dyn Channel>)
            .collect();
        // Router startup now restores reminders even before the first command.
        let scratch = (config.state_dir == std::path::Path::new("state"))
            .then(|| tempfile::tempdir().unwrap());
        if let Some(dir) = &scratch {
            config.state_dir = dir.path().into();
        }
        let router = build(Arc::new(config), pool, chans).unwrap();
        let (tx, rx) = mpsc::channel(128);
        let token = CancellationToken::new();
        let run = router.run(rx, token.clone());
        let handle = tokio::spawn(async move {
            let _scratch = scratch;
            run.await
        });
        (tx, token, handle)
    }

    async fn finish_router(token: CancellationToken, handle: tokio::task::JoinHandle<Result<()>>) {
        token.cancel();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("router should stop promptly")
            .unwrap()
            .unwrap();
    }

    async fn wait_until<F>(mut condition: F)
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !condition() {
            assert!(Instant::now() < deadline, "condition not met within 2s");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn dm(kind: ChannelKind, peer: &str, msg_id: &str, text: &str) -> InboundMessage {
        inbound(kind, ChatType::Dm, peer, peer, msg_id, text)
    }

    // ---- async router behaviour -------------------------------------------

    #[tokio::test]
    async fn reminders_private_local_while_busy() {
        let dir = tempfile::tempdir().unwrap();
        let kind = ChannelKind::Weixin;
        let channel = FakeChannel::new(kind, 2000);
        let worker = FakeWorker::new(false);
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
        cfg.channels.weixin.allow_from = Some(vec!["alice".into(), "bob".into()]);
        let (tx, stop, task) = spawn_router(cfg, pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "alice", "0", "block")).await.unwrap();
        wait_until(|| worker.started_texts() == ["block"]).await;
        for msg in [
            dm(kind, "eve", "1", "/remind 10m bad"),
            dm(kind, "alice", "1", "/remind 10m secret"),
            dm(kind, "alice", "1", "/remind 10m secret"),
            inbound(kind, ChatType::Group, "group", "alice", "2", "/reminders"),
            inbound(kind, ChatType::Dm, "alice", "bob", "3", "/cancel 1"),
            inbound(kind, ChatType::Dm, "alice", "bob", "4", "/reminders"),
            inbound(kind, ChatType::Dm, "else", "alice", "5", "/reminders"),
            dm(kind, "alice", "6", "/reminders"),
            dm(kind, "alice", "7", "/remind 1m MEDIA:/tmp/a"),
            dm(kind, "alice", "8", "/cancel 1"),
            dm(kind, "alice", "9", "/reminders"),
        ] {
            tx.send(msg).await.unwrap();
        }
        wait_until(|| channel.texts().len() >= 9).await;
        let replies = channel.texts_for_chat("alice");
        assert_eq!(replies.len(), 7);
        assert!(replies[0].contains("#1"));
        assert!(replies[1].contains("未找到"));
        assert!(replies[2].contains("暂无"));
        assert!(replies[3].contains("secret"));
        assert!(replies[4].contains("用法"));
        assert!(replies[5].contains("已取消"));
        assert!(replies[6].contains("暂无"));
        assert!(channel.texts_for_chat("group")[0].contains("私聊"));
        assert!(channel.texts_for_chat("else")[0].contains("暂无"));
        assert!(!channel.any_text_containing("MEDIA:"));
        assert_eq!(worker.started_texts(), ["block"]);
        finish_router(stop, task).await;
    }

    #[tokio::test]
    async fn reminders_recover_claim_and_recheck() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reminders.json");
        let kind = ChannelKind::Qqbot;
        let config = || {
            let mut cfg = router_config();
            cfg.state_dir = dir.path().into();
            cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
            cfg
        };
        let channel = FakeChannel::new(kind, 2000);
        let (tx, stop, task) = spawn_router(config(), HashMap::new(), vec![channel.clone()]);
        for (id, peer, text) in [
            ("1", "user", "/remind 1h once"),
            ("2", "user", "/remind daily 08:00 daily"),
            ("3", "blocked", "/remind 1h denied"),
            ("4", "changed", "/remind 1h rerouted"),
        ] {
            tx.send(inbound(kind, ChatType::Dm, "dest", peer, id, text))
                .await
                .unwrap();
        }
        wait_until(|| channel.texts().len() == 4).await;
        finish_router(stop, task).await;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
        let load =
            || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&path).unwrap()).unwrap();
        let mut snapshot = load();
        for item in snapshot["items"].as_array_mut().unwrap() {
            item["due"] = 86400.into();
        }
        std::fs::write(&path, snapshot.to_string()).unwrap();
        for round in 0..2 {
            let mut cfg = config();
            cfg.channels.qqbot.allow_from = Some(vec!["user".into(), "changed".into()]);
            cfg.agents.push(agent(
                "a2",
                vec![crate::config::Route {
                    channel: kind,
                    chat_id: None,
                    peer_id: Some("changed".into()),
                }],
            ));
            let channel = FakeChannel::new(kind, 2000);
            channel.set_fail_remaining(usize::from(round == 0));
            let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
            if round == 0 {
                wait_until(|| channel.any_text_containing("daily")).await;
                let sent = channel.sent.lock().unwrap();
                assert_eq!(sent[0].chat.chat_id, "dest");
                assert!(matches!(sent[0].reply_context, ReplyContext::Proactive));
            }
            tx.send(inbound(
                kind,
                ChatType::Dm,
                "dest",
                "user",
                "5",
                "/reminders",
            ))
            .await
            .unwrap();
            wait_until(|| channel.any_text_containing("失败")).await;
            finish_router(stop, task).await;
            assert_eq!(
                channel.attempts.load(Ordering::SeqCst),
                if round == 0 { 3 } else { 1 }
            );
            assert!(!channel.any_text_containing("denied"));
            assert!(!channel.any_text_containing("rerouted"));
            let due = load()["items"][1]["due"].as_u64().unwrap();
            assert_eq!(due % 86400, 0);
            assert!(due > std::time::UNIX_EPOCH.elapsed().unwrap().as_secs());
        }
    }

    #[tokio::test]
    async fn reminders_limits_and_successful_removal() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
        let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
        for i in 0..=16 {
            let text = if i == 15 {
                "/remind 1s ping"
            } else {
                "/remind 1d later"
            };
            tx.send(dm(channel.kind(), "u", &i.to_string(), text))
                .await
                .unwrap();
        }
        wait_until(|| channel.any_text_containing("上限")).await;
        wait_until(|| channel.any_text_containing("提醒 #16：ping")).await;
        tx.send(dm(channel.kind(), "u", "list", "/reminders"))
            .await
            .unwrap();
        wait_until(|| channel.texts().len() >= 19).await;
        assert!(!channel.texts().last().unwrap().contains("ping"));
        finish_router(stop, task).await;
    }

    #[tokio::test]
    async fn reminders_restart_replay_and_damaged_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reminders.json");
        for round in 0..2 {
            let mut cfg = router_config();
            cfg.state_dir = dir.path().into();
            let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
            let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
            tx.send(dm(channel.kind(), "u", "same", "/remind 10m test"))
                .await
                .unwrap();
            wait_until(|| channel.any_text_containing("#1")).await;
            let saved: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(saved["items"].as_array().unwrap().len(), 1);
            if round == 1 {
                std::fs::write(&path, "broken").unwrap();
                tx.send(dm(channel.kind(), "u", "cancel", "/cancel 1"))
                    .await
                    .unwrap();
                wait_until(|| channel.any_text_containing("不可用")).await;
                assert_eq!(std::fs::read_to_string(&path).unwrap(), "broken");
            }
            finish_router(stop, task).await;
        }
    }

    #[tokio::test]
    async fn reminders_corrupt_snapshot_preserved() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = router_config();
        cfg.state_dir = dir.path().into();
        let path = dir.path().join("reminders.json");
        std::fs::write(&path, "{broken").unwrap();
        let channel = FakeChannel::new(ChannelKind::Weixin, 2000);
        let (tx, stop, task) = spawn_router(cfg, HashMap::new(), vec![channel.clone()]);
        tx.send(dm(channel.kind(), "u", "1", "/remind 1h hi"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("不可用")).await;
        finish_router(stop, task).await;
        assert_eq!(std::fs::read_to_string(path).unwrap(), "{broken");
    }

    #[tokio::test]
    async fn help_is_local_while_busy_and_respects_admission() {
        let kind = ChannelKind::Weixin;
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(kind, 2000);
        let mut config = router_config();
        config.channels.weixin.allow_from = Some(vec!["owner".into()]);
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "owner", "1", "block")).await.unwrap();
        wait_until(|| worker.started_texts() == ["block"]).await;
        for (peer, id, text) in [
            ("stranger", "2", "/help"),
            ("owner", "2", " /help\n"),
            ("owner", "2", "/help"),
            ("owner", "3", "/status"),
        ] {
            tx.send(dm(kind, peer, id, text)).await.unwrap();
        }
        wait_until(|| channel.any_text_containing("waiting:")).await;
        let replies = channel.texts();
        assert_eq!(replies.len(), 2);
        assert_eq!(channel.texts_for_chat("owner"), replies);
        for cmd in [
            "/help",
            "/whoami",
            "/status",
            "/stop",
            "/new",
            "/jobs",
            "/model",
            "/model <id>",
            "/queue",
            "/clear",
            "/approve CODE",
            "/deny CODE",
        ] {
            assert!(replies[0].lines().any(|line| line.starts_with(cmd)));
        }
        assert!(replies[1].contains("waiting: 0"));
        assert_eq!(parse_command("/help me"), None);
        worker.gate.notify_one();
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn whoami_uses_only_the_admitted_dm_sender_even_when_shared_and_busy() {
        let wx = FakeChannel::new(ChannelKind::Weixin, 2000);
        let qq = FakeChannel::new(ChannelKind::Qqbot, 4000);
        let worker = FakeWorker::new(false);
        let mut config = router_config();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        config.channels.weixin.allow_from = Some(vec!["me@im.wechat".into()]);
        config.channels.qqbot.allow_from = Some(vec!["user".into(), "member".into()]);
        let (tx, token, handle) =
            spawn_router(config, pool_with(&worker), vec![wx.clone(), qq.clone()]);
        tx.send(dm(wx.kind(), "me@im.wechat", "1", "block"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts() == ["block"]).await;

        let mut request = dm(wx.kind(), "me@im.wechat", "2", " /whoami\t");
        request.reply_context = Some(ReplyContext::Weixin {
            context_token: Some("private-token".into()),
        });
        for message in [
            request,
            dm(qq.kind(), "stranger", "3", "/whoami"),
            inbound(
                qq.kind(),
                ChatType::Dm,
                "destination",
                "user",
                "3",
                "/whoami",
            ),
            inbound(
                qq.kind(),
                ChatType::Group,
                "group",
                "member",
                "4",
                "/whoami",
            ),
            dm(wx.kind(), "me@im.wechat", "5", "/status"),
        ] {
            tx.send(message).await.unwrap();
        }
        wait_until(|| wx.any_text_containing("waiting:")).await;
        assert_eq!(wx.texts().len(), 2);
        assert_eq!(wx.texts_for_chat("me@im.wechat")[0], "me@im.wechat");
        assert_eq!(qq.texts().len(), 2);
        assert_eq!(qq.texts_for_chat("destination"), ["user"]);
        assert_eq!(
            qq.texts_for_chat("group"),
            ["请私聊发送 /whoami 查看自己的 ID。"]
        );
        assert!(wx.any_text_containing("waiting: 0"));
        assert_eq!(worker.started_texts(), ["block"]);
        assert_eq!(parse_command("/whoami other"), None);
        worker.gate.notify_one();
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn attachment_only_prompt_and_native_reply() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let mut config = router_config();
        config.agents[0].home_dir = dir.path().into();
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
        let (tx, stop, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut message = dm(ChannelKind::Qqbot, "user", "m1", "");
        message.attachments.push(crate::types::InboundAttachment {
            filename: "../__image__.png".into(),
            content_type: Some("image/png".into()),
            client: reqwest::Client::new(),
            url: format!("http://{}/file", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
            aes_key: None,
        });
        tx.send(message).await.unwrap();
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        stream.read_exact(&mut [0; 4]).await.unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
            .await
            .unwrap();
        wait_until(|| !channel.media.lock().unwrap().is_empty()).await;
        assert_eq!(channel.texts(), ["received"]);
        let (path, context) = channel.media.lock().unwrap()[0].clone();
        assert_eq!(path.parent().unwrap(), dir.path().join(".inbox"));
        assert!(path.to_string_lossy().ends_with("__image__.png"));
        assert_eq!(std::fs::read(&path).unwrap(), b"abc");
        assert_eq!(
            worker.started_texts(),
            [format!(
                "[Attachment saved: {} (image/png)]",
                path.display()
            )]
        );
        assert!(matches!(context,ReplyContext::Qqbot{msg_id,msg_seq:2} if msg_id=="m1"));
        finish_router(stop, handle).await;
    }

    #[tokio::test]
    async fn prompt_reply_is_chunked_and_qq_sequence_increments() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Qqbot, 5);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        let mut msg = dm(ChannelKind::Qqbot, "user-1", "inbound-1", "long-text");
        msg.reply_context = Some(ReplyContext::Qqbot {
            msg_id: "qq-msg-9".into(),
            msg_seq: 77,
        });
        tx.send(msg).await.unwrap();

        wait_until(|| channel.sent.lock().unwrap().len() == 4).await;
        finish_router(token, handle).await;

        let sent = channel.sent.lock().unwrap();
        let texts: Vec<&str> = sent.iter().map(|m| m.text.as_str()).collect();
        assert_eq!(texts, vec!["12345", "67890", "ABCDE", "F"]);
        for (index, message) in sent.iter().enumerate() {
            match &message.reply_context {
                ReplyContext::Qqbot { msg_id, msg_seq } => {
                    assert_eq!(msg_id, "qq-msg-9");
                    assert_eq!(*msg_seq, (index + 1) as u32);
                }
                _ => panic!("expected qqbot reply context"),
            }
            assert_eq!(message.chat.chat_id, "user-1");
        }
    }

    #[tokio::test]
    async fn qq_missing_context_derives_msg_id_from_inbound() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Qqbot, "user-1", "inbound-42", "hi"))
            .await
            .unwrap();
        wait_until(|| channel.texts() == vec!["echo:hi".to_string()]).await;
        finish_router(token, handle).await;

        let sent = channel.sent.lock().unwrap();
        match &sent[0].reply_context {
            ReplyContext::Qqbot { msg_id, msg_seq } => {
                assert_eq!(msg_id, "inbound-42");
                assert_eq!(*msg_seq, 1);
            }
            _ => panic!("expected qqbot reply context"),
        }
    }

    #[tokio::test]
    async fn weixin_reply_reuses_context_token_and_missing_token_is_none() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 4);
        // "echo:long-text" is 14 chars -> several chunks, all with the token.
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        let mut first = dm(ChannelKind::Weixin, "peer-1", "w1", "long-text");
        // Fake worker returns a fixed long text for "long-text" prompts.
        first.reply_context = Some(ReplyContext::Weixin {
            context_token: Some("ctx-123".into()),
        });
        tx.send(first).await.unwrap();
        wait_until(|| channel.sent.lock().unwrap().len() == 4).await;

        tx.send(dm(ChannelKind::Weixin, "peer-1", "w2", "hi"))
            .await
            .unwrap();
        wait_until(|| channel.sent.lock().unwrap().len() == 6).await;
        finish_router(token, handle).await;

        let sent = channel.sent.lock().unwrap();
        for message in &sent[..4] {
            match &message.reply_context {
                ReplyContext::Weixin { context_token } => {
                    assert_eq!(context_token.as_deref(), Some("ctx-123"));
                }
                _ => panic!("expected weixin reply context"),
            }
        }
        assert_eq!(sent.concat_texts(), expected_weixin_chunks());
        for message in &sent[4..] {
            match &message.reply_context {
                ReplyContext::Weixin { context_token } => {
                    assert_eq!(context_token, &None);
                }
                _ => panic!("expected weixin reply context"),
            }
        }
    }

    fn expected_weixin_chunks() -> String {
        "1234567890ABCDEF".to_string()
    }

    trait ConcatTexts {
        fn concat_texts(&self) -> String;
    }

    impl ConcatTexts for [OutboundMessage] {
        fn concat_texts(&self) -> String {
            self.iter().take(4).map(|m| m.text.clone()).collect()
        }
    }

    #[tokio::test]
    async fn allowlist_empty_text_and_unmatched_messages_are_dropped() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let mut config = router_config();
        config.channels.weixin.allow_from = Some(vec!["friend".into()]);
        let (tx, token, handle) =
            spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);

        tx.send(dm(ChannelKind::Weixin, "stranger", "m1", "hello"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "friend", "m2", "   "))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert!(worker.started_texts().is_empty());
        assert!(channel.texts().is_empty());

        tx.send(dm(ChannelKind::Weixin, "friend", "m3", "hello"))
            .await
            .unwrap();
        wait_until(|| channel.texts() == vec!["echo:hello".to_string()]).await;
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn empty_allowlist_denies_everyone() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let mut config = router_config();
        config.channels.weixin.allow_from = Some(Vec::new());
        let (tx, token, handle) =
            spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);
        tx.send(dm(ChannelKind::Weixin, "friend", "m1", "hello"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert!(worker.started_texts().is_empty());
        assert!(channel.texts().is_empty());
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn unmatched_message_without_any_default_is_dropped() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Qqbot, 100);
        let mut config = router_config();
        config.default_agent = None;
        let (tx, token, handle) =
            spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);
        tx.send(dm(ChannelKind::Qqbot, "user", "m1", "hello"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert!(worker.started_texts().is_empty());
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn duplicate_inbound_ids_are_dropped_per_channel() {
        let worker = FakeWorker::new(false);
        let wx = FakeChannel::new(ChannelKind::Weixin, 100);
        let qq = FakeChannel::new(ChannelKind::Qqbot, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&wx), Arc::clone(&qq)],
        );

        tx.send(dm(ChannelKind::Weixin, "peer", "same-id", "hi-wx"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "same-id", "dup-wx"))
            .await
            .unwrap();
        // Same msg_id on the other channel is a different message.
        tx.send(dm(ChannelKind::Qqbot, "peer", "same-id", "hi-qq"))
            .await
            .unwrap();

        wait_until(|| wx.texts().len() == 1 && qq.texts().len() == 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(worker.started_texts(), vec!["hi-wx", "hi-qq"]);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn same_key_is_fifo_while_other_chats_advance() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        // Group chat: two different peers share the same queue.
        let first = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "grp",
            "alice",
            "m1",
            "block first",
        );
        tx.send(first).await.unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;

        let second = inbound(
            ChannelKind::Weixin,
            ChatType::Group,
            "grp",
            "bob",
            "m2",
            "second",
        );
        tx.send(second).await.unwrap();
        tx.send(dm(ChannelKind::Weixin, "other-chat", "m3", "other"))
            .await
            .unwrap();

        // The other chat completes while the group queue is still blocked,
        // and the group's second message has not started.
        wait_until(|| channel.any_text_containing("echo:other")).await;
        assert_eq!(worker.started_texts(), vec!["block first", "other"]);

        worker.gate.notify_one();
        wait_until(|| channel.texts_for_chat("grp").len() == 2).await;
        assert_eq!(
            channel.texts_for_chat("grp"),
            vec!["echo:block first", "echo:second"]
        );
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn new_session_waits_for_the_fifo_barrier() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "/new"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);

        worker.gate.notify_one();
        wait_until(|| channel.any_text_containing("sess-1")).await;
        assert_eq!(worker.new_calls.load(Ordering::SeqCst), 1);
        assert!(channel.any_text_containing("new session"));
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn new_session_failure_is_reported_as_an_error_reply() {
        let worker = FakeWorker::new(true);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "/new"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("error:")).await;
        assert!(channel.any_text_containing("failed to start new session"));
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn stop_bypasses_fifo_cancels_only_current_and_keeps_queue() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "after-stop"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "m3", "/stop"))
            .await
            .unwrap();

        wait_until(|| channel.any_text_containing("cancelled current turn")).await;
        // The queued job behind the cancelled prompt still runs.
        wait_until(|| channel.any_text_containing("echo:after-stop")).await;
        assert!(!channel.any_text_containing("echo:block first"));
        assert_eq!(*channel.typing.lock().unwrap(), [true, false, true, false]);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn status_bypasses_fifo_and_reports_queue_state() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "waiting-msg"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "m3", "  /status  "))
            .await
            .unwrap();

        wait_until(|| channel.any_text_containing("agent: a1")).await;
        let status = channel
            .texts()
            .into_iter()
            .find(|text| text.contains("agent: a1"))
            .unwrap();
        assert!(status.contains("phase: ready"), "{status}");
        assert!(status.contains("pid: 4242"), "{status}");
        assert!(status.contains("uptime: 7s"), "{status}");
        assert!(status.contains("session: sess-live"), "{status}");
        assert!(status.contains("active: true"), "{status}");
        assert!(status.contains("waiting: 1"), "{status}");

        worker.gate.notify_one();
        wait_until(|| channel.any_text_containing("echo:waiting-msg")).await;
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn stop_and_status_when_idle() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "/stop"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("nothing to cancel")).await;

        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "/status"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("agent: a1")).await;
        let status = channel
            .texts()
            .into_iter()
            .find(|text| text.contains("agent: a1"))
            .unwrap();
        assert!(status.contains("active: false"), "{status}");
        assert!(status.contains("waiting: 0"), "{status}");
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn queue_overflow_replies_busy_and_drops_the_message() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );

        tx.send(dm(ChannelKind::Weixin, "peer", "m-block", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        for i in 0..32 {
            tx.send(dm(
                ChannelKind::Weixin,
                "peer",
                &format!("m-q{i}"),
                &format!("queued-{i}"),
            ))
            .await
            .unwrap();
        }
        tx.send(dm(ChannelKind::Weixin, "peer", "m-overflow", "overflow"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("busy")).await;
        assert_eq!(worker.started_texts(), vec!["block first"]);

        worker.gate.notify_one();
        wait_until(|| channel.any_text_containing("echo:queued-31")).await;
        assert_eq!(worker.started_texts().len(), 33);
        assert!(!worker.started_texts().iter().any(|t| t == "overflow"));
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn worker_error_is_replied_and_queue_advances() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "boom"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "ok-after"))
            .await
            .unwrap();
        wait_until(|| channel.texts().len() == 2).await;
        let texts = channel.texts();
        assert!(texts[0].starts_with("error:"), "{texts:?}");
        assert!(texts[0].contains("worker exploded"), "{texts:?}");
        assert_eq!(texts[1], "echo:ok-after");
        assert_eq!(*channel.typing.lock().unwrap(), [true, false, true, false]);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn outbox_partial_delivery_replays_full_text_with_new_context() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = router_config();
        config.state_dir = dir.path().into();
        let kind = ChannelKind::Qqbot;
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(kind, 8);
        channel.fail_at.store(2, Ordering::SeqCst);
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "owner", "1", "long-text")).await.unwrap();
        tx.send(dm(kind, "owner", "2", "ok")).await.unwrap();
        wait_until(|| channel.any_text_containing("echo:ok")).await;
        tx.send(dm(kind, "owner", "3", "/last")).await.unwrap();
        tx.send(dm(kind, "owner", "4", "/help")).await.unwrap();
        wait_until(|| channel.any_text_containing("/help")).await;
        finish_router(token, handle).await;
        let sent = channel.sent.lock().unwrap();
        assert_eq!(sent[0].text, "12345678");
        let text: String = sent
            .iter()
            .filter(|m| {
                matches!(&m.reply_context,
            ReplyContext::Qqbot { msg_id, .. } if msg_id == "3")
            })
            .map(|m| m.text.as_str())
            .collect();
        assert!(
            text.contains("重复") && text.contains("1234567890ABCDEF"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn outbox_last_after_restart_is_local_scoped_and_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let config = || {
            let mut cfg = router_config();
            cfg.state_dir = dir.path().into();
            cfg.agents[0].session_scope = crate::config::SessionScope::Shared;
            cfg.channels.weixin.allow_from = Some(vec!["owner".into(), "other".into()]);
            cfg
        };
        let kind = ChannelKind::Weixin;
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(kind, 500);
        channel.set_fail_remaining(1);
        let (tx, token, handle) = spawn_router(config(), pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "owner", "1", "answer\nMEDIA:/private/file"))
            .await
            .unwrap();
        tx.send(dm(kind, "owner", "2", "next")).await.unwrap();
        wait_until(|| channel.any_text_containing("echo:next")).await;
        finish_router(token, handle).await;

        let channel = FakeChannel::new(kind, 500);
        let (tx, token, handle) = spawn_router(config(), pool_with(&worker), vec![channel.clone()]);
        tx.send(dm(kind, "owner", "3", "block")).await.unwrap();
        wait_until(|| worker.started_texts().len() == 3).await;
        for message in [
            dm(kind, "denied", "4", "/last"),
            inbound(kind, ChatType::Group, "owner", "owner", "4", "/last"),
            inbound(kind, ChatType::Dm, "owner", "other", "5", "/last"),
            inbound(kind, ChatType::Dm, "other", "owner", "6", "/last"),
            dm(kind, "owner", "7", "/last x"),
            dm(kind, "owner", "7", "/last"),
            dm(kind, "owner", "8", "/status"),
        ] {
            tx.send(message).await.unwrap();
        }
        wait_until(|| channel.any_text_containing("waiting:")).await;
        let replies = channel.texts();
        assert_eq!(replies.len(), 5);
        assert!(replies[0].contains("私聊"));
        assert!(replies[3].contains("/last"));
        assert!(replies[4].contains("waiting: 0"));
        assert!(!channel.any_text_containing("answer"));
        channel.set_fail_remaining(1);
        for id in ["9", "10", "11"] {
            tx.send(dm(kind, "owner", id, " /last\n")).await.unwrap();
        }
        wait_until(|| channel.texts().len() == 7).await;
        let replies = channel.texts();
        assert!(replies[5].contains("echo:answer") && replies[5].contains("附件"));
        assert!(!replies[6].contains("answer"));
        assert!(channel.media.lock().unwrap().is_empty());
        assert_eq!(worker.started_texts().len(), 3);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn outbox_records_failed_dm_without_media_or_reply_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = router_config();
        config.state_dir = dir.path().into();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        let kind = ChannelKind::Weixin;
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(kind, 100);
        channel.set_fail_remaining(1);
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![channel.clone()]);
        let mut msg = inbound(
            kind,
            ChatType::Dm,
            "original",
            "owner",
            "1",
            "answer\n见 /private/file\nMEDIA:/private/file",
        );
        msg.reply_context = Some(ReplyContext::Weixin {
            context_token: Some("secret".into()),
        });
        tx.send(msg).await.unwrap();
        tx.send(dm(kind, "owner", "2", "next")).await.unwrap();
        wait_until(|| channel.any_text_containing("echo:next")).await;
        finish_router(token, handle).await;
        let path = dir.path().join("outbox.json");
        let data = std::fs::read_to_string(&path).unwrap();
        for expected in ["original", "owner", "echo:answer"] {
            assert!(data.contains(expected));
        }
        for excluded in ["secret", "/private", "MEDIA:", "echo:next"] {
            assert!(!data.contains(excluded));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
    }

    #[tokio::test]
    async fn delivery_failure_stops_chunks_and_advances_queue() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = router_config();
        config.state_dir = dir.path().into();
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        channel.set_fail_remaining(1);
        let (tx, token, handle) =
            spawn_router(config, pool_with(&worker), vec![Arc::clone(&channel)]);
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "first"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "second"))
            .await
            .unwrap();

        wait_until(|| channel.texts() == vec!["echo:second".to_string()]).await;
        assert_eq!(worker.started_texts(), vec!["first", "second"]);
        // Exactly one failed attempt plus the successful second delivery.
        assert_eq!(channel.attempts.load(Ordering::SeqCst), 2);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn missing_worker_reports_error_and_unavailable_status() {
        let channel = FakeChannel::new(ChannelKind::Weixin, 1000);
        let (tx, token, handle) =
            spawn_router(router_config(), HashMap::new(), vec![Arc::clone(&channel)]);
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "hello"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("unavailable")).await;

        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "/status"))
            .await
            .unwrap();
        wait_until(|| channel.any_text_containing("phase: unavailable")).await;
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn unknown_slash_text_is_an_ordinary_prompt() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "/hello"))
            .await
            .unwrap();
        tx.send(dm(ChannelKind::Weixin, "peer", "m2", "/new please"))
            .await
            .unwrap();
        wait_until(|| channel.texts().len() == 2).await;
        assert_eq!(channel.texts(), vec!["echo:/hello", "echo:/new please"]);
        assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn shutdown_joins_tasks_blocked_in_a_prompt() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        // Cancellation must abandon the blocked prompt and join the task.
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn inbound_closure_joins_tasks_blocked_in_a_prompt() {
        let worker = FakeWorker::new(false);
        let channel = FakeChannel::new(ChannelKind::Weixin, 100);
        let (tx, _token, handle) = spawn_router(
            router_config(),
            pool_with(&worker),
            vec![Arc::clone(&channel)],
        );
        tx.send(dm(ChannelKind::Weixin, "peer", "m1", "block first"))
            .await
            .unwrap();
        wait_until(|| worker.started_texts().len() == 1).await;
        // Closing the inbound channel ends the router loop; queue tasks
        // blocked in a prompt must be cancelled and joined, not hang.
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("router should stop promptly when inbound closes")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn build_rejects_duplicate_channel_kinds() {
        let worker = FakeWorker::new(false);
        let first: Arc<dyn Channel> =
            FakeChannel::new(ChannelKind::Weixin, 100) as Arc<dyn Channel>;
        let second: Arc<dyn Channel> =
            FakeChannel::new(ChannelKind::Weixin, 100) as Arc<dyn Channel>;
        let pool: Arc<dyn WorkerPool> = Arc::new(FakePool {
            map: pool_with(&worker),
        });
        let err = build(Arc::new(router_config()), pool, vec![first, second])
            .err()
            .unwrap();
        assert!(format!("{err:#}").contains("duplicate"), "{err:#}");
    }

    // ---- private queue management and progress -----------------------------
    #[tokio::test(start_paused = true)]
    async fn queue_private_view_uses_original_chat_and_sender() {
        let worker = FakeWorker::new(false);
        let ch = FakeChannel::new(ChannelKind::Qqbot, 2000);
        let mut config = router_config();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
        let k = ch.kind();
        tx.send(dm(k, "me", "1", "block secret")).await.unwrap();
        wait_until(|| !worker.started_texts().is_empty()).await;
        tokio::time::advance(Duration::from_secs(12)).await;
        for msg in [
            dm(k, "me", "2", "我的待办\n第二行"),
            inbound(k, ChatType::Dm, "me", "other", "3", "secret sender"),
            inbound(k, ChatType::Dm, "else", "me", "4", "secret chat"),
            dm(k, "me", "5", "/new"),
            dm(k, "me", "6", " /queue "),
            dm(k, "other", "7", "/queue"),
            inbound(k, ChatType::Group, "room", "me", "8", "/queue"),
            dm(k, "me", "9", "/status"),
        ] {
            tx.send(msg).await.unwrap();
        }
        wait_until(|| ch.any_text_containing("waiting:")).await;
        let replies = ch.texts();
        assert_eq!(replies.len(), 4, "{replies:?}");
        assert!(replies[0].contains("已运行 12 秒"));
        assert!(replies[0].contains("排队 2"));
        assert!(replies[0].contains("我的待办 第二行"));
        assert!(replies[0].contains("/new"));
        assert!(!replies[0].contains("secret"));
        assert!(!replies[1].contains("已运行"));
        assert!(replies[1].contains("排队 0"));
        assert!(replies[2].contains("私聊"));
        assert!(replies[3].contains("waiting: 4"));
        finish_router(token, handle).await;
    }

    #[tokio::test]
    async fn queue_clear_frees_capacity_preserving_active_and_foreign_fifo() {
        let worker = FakeWorker::new(false);
        let ch = FakeChannel::new(ChannelKind::Weixin, 2000);
        let mut config = router_config();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
        let k = ch.kind();
        tx.send(dm(k, "me", "start", "block")).await.unwrap();
        wait_until(|| !worker.started_texts().is_empty()).await;
        for msg in [
            dm(k, "me", "new", "/new"),
            inbound(k, ChatType::Dm, "me", "other", "a", "keep sender"),
            dm(k, "me", "model", "/model test"),
            inbound(k, ChatType::Dm, "else", "me", "b", "keep chat"),
        ] {
            tx.send(msg).await.unwrap();
        }
        for i in 4..QUEUE_WAITING_CAPACITY {
            tx.send(dm(k, "me", &i.to_string(), "drop")).await.unwrap();
        }
        for msg in [
            inbound(k, ChatType::Group, "room", "me", "g", "/clear"),
            dm(k, "me", "clear", "/clear"),
            dm(k, "me", "after", "accepted"),
            dm(k, "me", "clear", "/clear"),
            dm(k, "me", "status", "/status"),
        ] {
            tx.send(msg).await.unwrap();
        }
        wait_until(|| ch.any_text_containing("waiting:")).await;
        assert!(ch.any_text_containing("已清理 30"), "{:?}", ch.texts());
        assert!(ch.any_text_containing("waiting: 3"));
        assert!(!ch.any_text_containing("busy"));
        assert_eq!(worker.started_texts(), ["block"]);
        worker.gate.notify_one();
        wait_until(|| ch.any_text_containing("echo:accepted")).await;
        assert_eq!(
            worker.started_texts(),
            ["block", "keep sender", "keep chat", "accepted"]
        );
        assert_eq!(worker.new_calls.load(Ordering::SeqCst), 0);
        finish_router(token, handle).await;
    }

    #[tokio::test(start_paused = true)]
    async fn queue_progress_once_private_proactive_preserves_reply() {
        let worker = FakeWorker::new(false);
        let ch = FakeChannel::new(ChannelKind::Qqbot, 2000);
        let mut config = router_config();
        config.agents[0].session_scope = crate::config::SessionScope::Shared;
        let (tx, token, handle) = spawn_router(config, pool_with(&worker), vec![ch.clone()]);
        let k = ch.kind();
        tx.send(dm(k, "me", "1", "block secret")).await.unwrap();
        wait_until(|| !worker.started_texts().is_empty()).await;
        tx.send(dm(k, "me", "2", "secret followup")).await.unwrap();
        tx.send(dm(k, "other", "3", "foreign")).await.unwrap();
        tokio::time::advance(Duration::from_secs(59)).await;
        tokio::task::yield_now().await;
        assert!(ch.texts().is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        {
            let sent = ch.sent.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].chat.chat_id, "me");
            assert!(matches!(sent[0].reply_context, ReplyContext::Proactive));
            let text = &sent[0].text;
            assert!(text.contains("60 秒") && text.contains("排队 1") && text.contains("/stop"));
            assert!(!text.contains("secret") && !text.contains("foreign"));
        }
        tokio::time::advance(Duration::from_secs(120)).await;
        worker.gate.notify_one();
        wait_until(|| ch.any_text_containing("echo:foreign")).await;
        tokio::time::advance(Duration::from_secs(120)).await;
        tokio::task::yield_now().await;
        assert_eq!(ch.texts().len(), 4);
        assert!(matches!(&ch.sent.lock().unwrap()[1].reply_context,
            ReplyContext::Qqbot { msg_id, msg_seq: 1 } if msg_id == "1"));
        finish_router(token, handle).await;
    }
}
