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

mod local;
mod queue;
use queue::{QueueHandle, enqueue};
mod recall;
mod reminders;
mod tools;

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
/status 查看通道、回合时长、排队数，以及可用的计划和用量
/stop 停止当前请求，保留排队消息
/full 查看最近一条省略了过程输出的回复全文
/new 排队开启新会话，按配置先保存记忆（可用 /stop 跳过保存）
/model 查看当前和可用模型
/model <id> 排队切换模型
/jobs 查看配置的定时任务、最近结果和失败状态

以下命令仅限私聊
/queue 查看运行时长与我的待办
/clear 清空我的排队任务，不停止当前任务
/approve CODE 仅允许本次权限请求（ask）
/deny CODE 拒绝本次权限请求（ask）
/remind 10m 喝水
/remind daily 08:00 吃早餐（{timezone}）
/reminders 查看我的提醒和助手创建的任务
/cancel <id> 取消我的提醒或任务
/last 补领发送失败的回复
/recall 关键词 搜索记忆和历史（单主人）

请直接输入命令，不带附件。引用内容和语音转写不会触发命令。
可以发图片或文件让助手查看。开启工具后，私聊可请助手设置提醒或定时执行任务。";

pub fn parse_command(text: &str) -> Option<SlashCommand> {
    match text.trim() {
        "/help" => Some(SlashCommand::Help),
        "/whoami" => Some(SlashCommand::Whoami),
        "/new" => Some(SlashCommand::New),
        "/stop" => Some(SlashCommand::Stop),
        "/status" => Some(SlashCommand::Status),
        "/jobs" => Some(SlashCommand::Jobs),
        "/full" => Some(SlashCommand::Full),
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

type DedupKey = (ChannelKind, String);

/// Bounded TTL deduplication cache keyed by `(channel, msg_id)`.
///
/// Entries expire `ttl` after first insertion (duplicates do not refresh
/// the timestamp). When capacity is exceeded the oldest inserted entries
/// are evicted first. Stale queue entries left behind by expiry/reinsertion
/// are recognized by their insertion timestamp and never evict a newer
/// entry for the same key.
#[derive(Debug)]
struct DedupCache {
    entries: HashMap<DedupKey, Instant>,
    order: VecDeque<(DedupKey, Instant)>,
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
    fn seen(&mut self, key: DedupKey, now: Instant) -> bool {
        self.prune_expired(now);
        if let Some(&inserted) = self.entries.get(&key) {
            if !self.expired(inserted, now) {
                return true;
            }
            self.entries.remove(&key);
        }
        // Evict first so one overflow never doubles the ring buffer.
        while self.entries.len() >= self.capacity {
            let Some((old_key, inserted)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&old_key) == Some(&inserted) {
                self.entries.remove(&old_key);
            }
        }
        self.entries.insert(key.clone(), now);
        self.order.push_back((key, now));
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

struct Job {
    peer_id: Option<String>,
    turn: TurnKey,
    chat: ChatKey,
    schedule: Option<scheduler::Run>,
    kind: JobKind,
    /// Reply context template for outbound chunks (QQ `msg_seq` is
    /// overwritten per chunk during delivery).
    reply_base: ReplyContext,
    channel: Arc<dyn Channel>,
}

struct RouterShared {
    reminder_error: std::sync::atomic::AtomicBool,
    cleanup_errors: HashMap<String, Arc<std::sync::atomic::AtomicBool>>,
    reminders: mpsc::Sender<reminders::Request>,
    wx_replies: local::Replies,
    qq_replies: local::Replies,
    full_replies: local::FullReplies,
    approvals: Arc<approvals::Pending>,
    statuses: Vec<Arc<scheduler::Status>>,
    config: Arc<Config>,
    workers: Arc<dyn WorkerPool>,
    channels: HashMap<ChannelKind, Arc<dyn Channel>>,
    queues: Mutex<HashMap<TurnKey, QueueHandle>>,
}

impl RouterShared {
    fn unloaded(&self, kind: ChannelKind) -> bool {
        !self.channels.contains_key(&kind)
            && match kind {
                ChannelKind::Weixin => self.config.channels.weixin.enabled,
                ChannelKind::Qqbot => self.config.channels.qqbot.enabled,
            }
    }

    fn lock_queues(&self) -> MutexGuard<'_, HashMap<TurnKey, QueueHandle>> {
        self.queues.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn queue_snapshot(
        &self,
        key: &TurnKey,
        message: &InboundMessage,
    ) -> (Option<Duration>, usize, bool) {
        match self.lock_queues().get(key) {
            Some(handle) => handle.snapshot(message),
            None => (None, 0, false),
        }
    }
}

enum EnqueueOutcome {
    Queued,
    Cancelled,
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

fn reply_context(base: &ReplyContext, chat: &ChatKey, offset: usize) -> ReplyContext {
    if let ReplyContext::Qqbot { msg_id, msg_seq } = base {
        let limit = match chat.chat_type {
            crate::types::ChatType::Dm => 4,
            crate::types::ChatType::Group => 5,
        };
        let seq = msg_seq.saturating_add(u32::try_from(offset).unwrap_or(u32::MAX));
        if seq > limit {
            return ReplyContext::Proactive;
        }
        return ReplyContext::Qqbot {
            msg_id: msg_id.clone(),
            msg_seq: seq,
        };
    }
    base.clone()
}

async fn deliver_text(
    channel: &Arc<dyn Channel>,
    chat: &crate::types::ChatKey,
    base: &ReplyContext,
    text: &str,
    shutdown: &CancellationToken,
) -> bool {
    deliver(
        channel,
        chat,
        base,
        text,
        vec![],
        &AtomicUsize::new(0),
        shutdown,
    )
    .await
}

async fn deliver(
    channel: &Arc<dyn Channel>,
    chat: &ChatKey,
    base: &ReplyContext,
    text: &str,
    paths: Vec<crate::media::MediaPath>,
    sequence: &AtomicUsize,
    shutdown: &CancellationToken,
) -> bool {
    let send_text = async |text: &str| {
        let text = channel.format_text(text);
        for chunk in chunks(&text, channel.max_chars()) {
            let send = channel.send_chunk(OutboundMessage {
                chat: chat.clone(),
                text: chunk.to_string(),
                reply_context: reply_context(base, chat, sequence.fetch_add(1, Ordering::SeqCst)),
            });
            match shutdown.run_until_cancelled(send).await {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    tracing::warn!(channel=?channel.kind(), %error, "failed to deliver reply; dropping remaining chunks");
                    return false;
                }
                None => return false,
            }
        }
        true
    };
    if !send_text(text).await {
        return false;
    }
    let mut warnings = Vec::new();
    for path in paths {
        let name = crate::media::sanitize(&path.path.to_string_lossy());
        let slot = sequence.fetch_add(1, Ordering::SeqCst);
        let send = channel.send_media(chat.clone(), reply_context(base, chat, slot), path);
        let Some(result) = shutdown.run_until_cancelled(send).await else {
            return false;
        };
        if let Err(error) = result {
            tracing::warn!(channel=?channel.kind(), %error, "attachment delivery failed");
            if error.is::<crate::media::LocalRead>() {
                // Reuse only an unsent slot, never a late tool receipt's number.
                let _ =
                    sequence.compare_exchange(slot + 1, slot, Ordering::SeqCst, Ordering::SeqCst);
                warnings.push(format!("附件未发送：{name}"));
            } else {
                warnings.push(format!("无法确认附件是否送达：{name}"));
            }
        }
    }
    if warnings.is_empty() {
        return true;
    }
    send_text(&warnings.join("\n")).await;
    false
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

// The initial indicator is sent alongside the prompt. Only Weixin is
// refreshed: QQ typing uses a passive reply sequence number.
async fn refresh_typing(job: &Job) {
    let mut timer = tokio::time::interval(Duration::from_secs(5));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await;
    loop {
        timer.tick().await;
        typing(job, true).await;
    }
}

async fn execute_job(
    shared: &Arc<RouterShared>,
    job: Job,
    shutdown: &CancellationToken,
) -> &'static str {
    let channel = Arc::clone(&job.channel);
    let chat = job.chat.clone();
    let base = job.reply_base.clone();
    let Some(worker) = shared.workers.worker(&job.turn.agent) else {
        if job.schedule.is_some() {
            return "unavailable";
        }
        let delivered = deliver_text(
            &channel,
            &chat,
            &base,
            &format!("error: agent `{}` unavailable", job.turn.agent),
            shutdown,
        )
        .await;
        shared.replies(chat.channel).record(delivered);
        return "unavailable";
    };

    // Keep gateway notices out of agent transcripts and MEDIA: parsing.
    let with_notices = |mut text: String, missing: usize| {
        if missing > 0 {
            text = format!(
                "有 {missing} 个附件未保存，无法提供给 agent。请检查下载和 .inbox 目录。\n{text}"
            );
        }
        if job.schedule.is_none()
            && let Some(notice) = worker.take_notice(&chat)
        {
            format!("{notice}\n{text}")
        } else {
            text
        }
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
            let mut images = Vec::new();
            let mut missing = 0usize;
            if !attachments.is_empty() {
                let save = async {
                    for attachment in attachments {
                        let result = attachment
                            .save_for_prompt(&agent.home_dir, images.len() < 4)
                            .await;
                        if !prompt.is_empty() {
                            prompt.push('\n');
                        }
                        match result {
                            Ok((path, image)) => {
                                images.extend(image);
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
                            Err(_) => {
                                missing += 1;
                                prompt.push_str("[Attachment could not be saved]");
                            }
                        }
                    }
                };
                if !queue::download(shared, &job.turn, shutdown, save).await {
                    return "cancelled";
                }
            }
            // Start typing first, but a slow IM endpoint must not delay
            // registering the prompt for /stop.
            let typing_slot = job.schedule.is_none() && channel.typing_uses_reply(&chat);
            let sequence = Arc::new(AtomicUsize::new(usize::from(typing_slot)));
            let approval = approvals::callback(shared, &job, sequence.clone(), shutdown);
            let context = crate::acp::PromptContext {
                saving_memory: false,
                images,
                sender: job
                    .peer_id
                    .clone()
                    .or_else(|| Some(job.schedule.as_ref()?.reminder.as_ref()?.sender.clone())),
                tools: tools::handler(shared, &job, agent, sequence.clone()),
                approval,
                scheduled: job.schedule.as_ref().map(|s| s.policy.clone()),
            };
            let result = {
                let turn = async {
                    tokio::join!(biased; typing(&job,true), async {
                        worker.prompt_with_context(job.chat.clone(), prompt,context).await
                    })
                    .1
                };
                tokio::pin!(turn);
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => None,
                    result = &mut turn => Some(result),
                    _ = refresh_typing(&job), if job.schedule.is_none() && chat.channel==ChannelKind::Weixin => unreachable!(),
                    _ = tokio::time::sleep(job.schedule.as_ref().map_or(Duration::ZERO, |run| run.timeout)), if job.schedule.is_some() => {
                        // Keep the FIFO occupied until the worker cancels or retires the generation.
                        let _=worker.cancel(job.chat.clone()).await;
                        let _=shutdown.run_until_cancelled(&mut turn).await;
                        return "timeout";
                    }
                }
            };
            typing(&job, false).await;
            let Some(result) = result else {
                return "cancelled";
            };
            let _order = shared.replies(chat.channel).reserve(&chat).await;
            let (reply, partial) = match result {
                Ok(TurnResult::Completed(reply)) => (reply, false),
                Ok(TurnResult::Partial(reply)) => (reply.into(), true),
                Ok(TurnResult::Cancelled) => {
                    // The `/stop` acknowledgement is the response for a
                    // cancelled turn; queued jobs proceed normally.
                    return "cancelled";
                }
                Err(error) => {
                    if job.schedule.is_none() {
                        let text = with_notices(format!("error: {error}"), missing);
                        shared.replies(chat.channel).record(
                            deliver(&channel, &chat, &base, &text, vec![], &sequence, shutdown)
                                .await,
                        );
                    } else {
                        tracing::warn!(%error, "scheduled prompt failed");
                    }
                    return "failed";
                }
            };
            if !partial && job.schedule.is_some() && scheduler::silent(&reply.text) {
                return "silent";
            }
            let (mut text, paths) = if partial {
                (reply.text.clone(), Vec::new())
            } else {
                crate::media::extract(&reply.text, &agent.home_dir)
            };
            // Files from every step are still sent. A cut-off reply may have
            // no conclusion yet, so it stays whole.
            if !partial && agent.reply_mode == crate::config::ReplyMode::Final {
                let (conclusion, hint) = reply.conclusion_with_hint();
                let (last, _) = crate::media::extract(conclusion, &agent.home_dir);
                if last.trim() != text.trim() {
                    shared
                        .full_replies
                        .save(&chat, std::mem::replace(&mut text, last.trim().into()));
                    if hint {
                        text.push_str("\n（已省略过程输出，发送 /full 查看全文）");
                    }
                }
            }
            if text.trim().is_empty() && paths.is_empty() {
                text = "agent 未返回文本。请先确认操作结果，避免重复执行。".into();
            }
            if let Some(run) = &job.schedule {
                text.push_str(&scheduler::skipped_note(
                    run.policy.skipped.load(Ordering::Relaxed),
                ));
            }
            let text = with_notices(text, missing);
            if !deliver(&channel, &chat, &base, &text, paths, &sequence, shutdown).await {
                if let Some(peer) = job.peer_id {
                    outbox::record(
                        &shared.config.state_dir,
                        job.turn.agent,
                        chat,
                        peer,
                        &text,
                        &reply.text,
                    )
                    .await;
                }
                return "delivery failed";
            }
            if partial {
                return "failed";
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
                Err(error) if error.is::<crate::acp::TurnCancelled>() => return "cancelled",
                Err(error) => format!("error: {error:#}"),
            };
            let _order = shared.replies(chat.channel).reserve(&chat).await;
            let text = with_notices(text, 0);
            shared
                .replies(chat.channel)
                .record(deliver_text(&channel, &chat, &base, &text, shutdown).await);
        }
        JobKind::NewSession => {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => None,
                result = worker.reset_session(job.turn.chat) => Some(result),
            };
            let Some(result) = result else {
                return "cancelled";
            };
            let text = match result {
                Ok(reset) => {
                    let mut text = format!("new session started: {}", reset.session_id);
                    if reset.memory_failed {
                        text.push_str("\n旧会话记忆未保存或无法确认，请检查权限配置和日志。");
                    }
                    text
                }
                Err(error) if error.is::<crate::acp::TurnCancelled>() => return "cancelled",
                Err(error) => format!("error: failed to start new session: {error}"),
            };
            let _order = shared.replies(chat.channel).reserve(&chat).await;
            let text = with_notices(text, 0);
            shared
                .replies(chat.channel)
                .record(deliver_text(&channel, &chat, &base, &text, shutdown).await);
        }
    }
    "ok"
}

fn channel_allows(config: &Config, kind: ChannelKind, peer_id: &str) -> bool {
    let allow_from = match kind {
        ChannelKind::Weixin => &config.channels.weixin.allow_from,
        ChannelKind::Qqbot => &config.channels.qqbot.allow_from,
    };
    crate::config::admits(allow_from.as_deref(), peer_id)
}

fn phase_name(phase: WorkerPhase) -> &'static str {
    match phase {
        WorkerPhase::Starting => "starting",
        WorkerPhase::Ready => "ready",
        WorkerPhase::Backoff => "backoff",
        WorkerPhase::Stopping => "stopping",
    }
}

fn status_text(shared: &RouterShared, turn: &TurnKey, message: &InboundMessage) -> String {
    let (elapsed, waiting, own) = shared.queue_snapshot(turn, message);
    let mut details = String::new();
    if shared
        .cleanup_errors
        .get(&turn.agent)
        .is_some_and(|failed| failed.load(Ordering::Relaxed))
    {
        details.push_str("\n.inbox 清理失败，请检查目录和权限。将在下次清理时重试。");
    }
    if shared.reminder_error.load(Ordering::Relaxed) {
        details.push_str("\nreminders.json 暂不可用，正在重试。请查看 /reminders。");
    }
    if let Some(elapsed) = elapsed {
        details.push_str(&format!("\nturn: {}s", elapsed.as_secs()));
    }
    let (phase, pid, uptime, session, prompting) = match shared.workers.worker(&turn.agent) {
        Some(worker) => {
            let status = worker.status(&turn.chat);
            for warning in worker.storage_warnings(&turn.chat) {
                details.push('\n');
                details.push_str(warning);
            }
            if own && let Some(plan) = status.plan {
                details.push_str(&format!("\nplan: {plan}"));
            }
            if (own || (elapsed.is_none() && turn.chat == message.chat))
                && let Some(usage) = status.usage
            {
                details.push_str(&format!("\nusage: {usage}"));
            }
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
    let active = elapsed.is_some() || prompting;
    let mut channels = Vec::new();
    for (kind, name) in [
        (ChannelKind::Weixin, "weixin"),
        (ChannelKind::Qqbot, "qqbot"),
    ] {
        if let Some(ch) = shared.channels.get(&kind) {
            let failures = shared.replies(kind).failures();
            let mut state = format!("{name}: {}", ch.status());
            if failures > 0 {
                state.push_str(&format!("（本进程内 {failures} 次本地回复未送达）"));
            }
            channels.push(state);
        } else if kind == ChannelKind::Weixin && shared.config.channels.weixin.enabled {
            channels.push("weixin: unavailable (check weixin-credentials.json and restart)".into());
        }
    }
    let channels = channels.join(", ");
    format!(
        "agent: {}\nphase: {phase}\npid: {pid}\nuptime: {uptime}\nsession: {session}\nactive: {active}\nwaiting: {waiting}{details}\nchannels: {channels}",
        turn.agent
    )
}

async fn handle_stop(
    shared: &RouterShared,
    turn: &TurnKey,
    shutdown: &CancellationToken,
) -> Option<String> {
    if queue::stop_download(shared, turn) {
        return Some("cancelled current turn".into());
    }
    match shared.workers.worker(&turn.agent) {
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
    }
}

fn enqueue_schedule(
    shared: &Arc<RouterShared>,
    joinset: &mut JoinSet<()>,
    shutdown: &CancellationToken,
    event: scheduler::Event,
) {
    match event {
        scheduler::Event::Notice {
            deliver: chat,
            text,
            sent,
        } => {
            let Some(channel) = shared.channels.get(&chat.channel).cloned() else {
                return;
            };
            let stop = shutdown.clone();
            let key = chat.clone();
            shared
                .replies(key.channel)
                .spawn(&key, joinset, shutdown, async move {
                    let result =
                        deliver_text(&channel, &chat, &ReplyContext::Proactive, &text, &stop).await;
                    if let Some(sent) = sent {
                        let _ = sent.send(result);
                    }
                    result
                });
        }
        scheduler::Event::Prompt {
            agent,
            deliver,
            run,
            prompt,
        } => {
            let Some(channel) = shared.channels.get(&deliver.channel) else {
                if let Some(done) = run.done {
                    let _ = done.send("channel disabled");
                }
                return;
            };
            enqueue(
                shared,
                joinset,
                Job {
                    peer_id: None,
                    turn: turn_key(&shared.config, &agent, &deliver),
                    chat: deliver,
                    schedule: Some(run),
                    kind: JobKind::Prompt(prompt, vec![]),
                    reply_base: ReplyContext::Proactive,
                    channel: channel.clone(),
                },
                shutdown,
            );
        }
    }
}

async fn handle_message(
    shared: &Arc<RouterShared>,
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
    if message.text.trim().is_empty() && message.attachments.is_empty() && message.quote.is_none() {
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
        let scan = request.and_then(|query| recall::start(&shared.config, &turn.agent, query));
        let stop = shutdown.clone();
        let chat = message.chat.clone();
        shared
            .replies(chat.channel)
            .spawn(&message.chat, joinset, shutdown, async move {
                let reply = match scan {
                    Err(text) => text.into(),
                    Ok(scan) => scan.await.unwrap_or_else(|_| "本地检索失败。".into()),
                };
                deliver_text(&channel, &chat, &base, &reply, &stop).await
            });
        return;
    }
    if message.attachments.is_empty() && reminders::matches(&message.text) {
        let (reply, rx) = tokio::sync::oneshot::channel();
        let chat = message.chat.clone();
        let stop = shutdown.clone();
        let requests = shared.reminders.clone();
        let req = reminders::Request {
            tool: None,
            receipt: None,
            message,
            agent: turn.agent,
            reply,
        };
        shared
            .replies(chat.channel)
            .spawn(&chat.clone(), joinset, shutdown, async move {
                let _ = requests.try_send(req);
                let text = rx
                    .await
                    .unwrap_or(Err("提醒暂不可用，请稍后再试。"))
                    .unwrap_or_else(String::from);
                deliver_text(&channel, &chat, &base, &text, &stop).await
            });
        return;
    }
    if message.attachments.is_empty() && message.text.split_whitespace().next() == Some("/last") {
        let dir = shared.config.state_dir.clone();
        let stop = shutdown.clone();
        shared.replies(message.chat.channel).spawn(
            &message.chat.clone(),
            joinset,
            shutdown,
            async move {
                outbox::handle(&dir, &turn.agent, &message, &channel, &base, &stop)
                    .await
            },
        );
        return;
    }
    if let Some(text) = queue::command(shared, &turn, &message) {
        shared.local_reply(joinset, &message, shutdown, text);
        return;
    }
    let kind = match command {
        // Local commands bypass the FIFO while a turn is in flight.
        Some(SlashCommand::Help) => {
            shared.local_reply(
                joinset,
                &message,
                shutdown,
                HELP.replace("{timezone}", shared.config.reminder_zone()),
            );
            return;
        }
        Some(SlashCommand::Whoami) => {
            // Shared sessions use a synthetic group key, never the sender's identity.
            let text = match message.chat.chat_type {
                crate::types::ChatType::Dm => message.peer_id.as_str(),
                crate::types::ChatType::Group => "请私聊发送 /whoami 查看自己的 ID。",
            };
            shared.local_reply(joinset, &message, shutdown, text);
            return;
        }
        Some(SlashCommand::Stop) => {
            if let Some(text) = handle_stop(shared, &turn, shutdown).await {
                shared.local_reply(joinset, &message, shutdown, text);
            }
            return;
        }
        Some(SlashCommand::Status) => {
            let text = status_text(shared, &turn, &message);
            shared.local_reply(joinset, &message, shutdown, text);
            return;
        }
        Some(SlashCommand::Full) => {
            let state = shared.clone();
            let stop = shutdown.clone();
            let chat = message.chat;
            shared.replies(chat.channel).spawn(&chat.clone(), joinset, shutdown, async move {
                let text = state.full_replies.get(&chat).unwrap_or_else(|| {
                    "没有可查看的全文。这里只保留最近一条省略过内容的回复，重启后清空，更早的请查看 conversations 目录。".into()
                });
                deliver_text(&channel, &chat, &base, &text, &stop).await
            });
            return;
        }
        Some(SlashCommand::Jobs) => {
            let lines: Vec<_> = shared
                .config
                .schedules
                .iter()
                .zip(&shared.statuses)
                .map(|(job, status)| {
                    format!(
                        "{} ({}): {}",
                        crate::acp::clean_summary(&job.name),
                        job.agent,
                        status.describe()
                    )
                })
                .collect();
            let text = if lines.is_empty() {
                "no scheduled jobs".into()
            } else {
                lines.join("\n")
            };
            shared.local_reply(joinset, &message, shutdown, text);
            return;
        }
        // Model changes and /new are FIFO barriers.
        Some(SlashCommand::New) => JobKind::NewSession,
        Some(SlashCommand::Model(id)) => JobKind::Model(id),
        None => {
            let text = match message.quote {
                Some(quote) => format!("{quote}\n{}", message.text),
                None => message.text,
            };
            JobKind::Prompt(text, message.attachments)
        }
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
        let chat = message.chat;
        let stop = shutdown.clone();
        shared
            .replies(chat.channel)
            .spawn(&chat.clone(), joinset, shutdown, async move {
                deliver_text(&channel, &chat, &base, &text, &stop).await
            });
    }
}

struct RouterImpl {
    requests: mpsc::Receiver<reminders::Request>,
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
            for agent in &shared.config.agents {
                if let Some(failed) = shared.cleanup_errors.get(&agent.name) {
                    joinset.spawn(crate::media::maintain_inbox(
                        agent.home_dir.clone(),
                        agent.inbox_retention_days,
                        failed.clone(),
                        internal_shutdown.clone(),
                    ));
                }
            }
            let (events, mut due) = mpsc::channel(32);
            joinset.spawn(reminders::run(
                shared.clone(),
                self.requests,
                events.clone(),
                internal_shutdown.clone(),
            ));
            scheduler::start(
                &shared.config,
                &shared.statuses,
                |kind| shared.unloaded(kind),
                &mut joinset,
                &internal_shutdown,
                events,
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
                    Some(event) = due.recv() => enqueue_schedule(&shared, &mut joinset, &internal_shutdown, event),
                    maybe = inbound.recv() => {
                        let Some(message) = maybe else {
                            break;
                        };
                        handle_message(
                            &shared,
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
    let (reminders, requests) = mpsc::channel(32);
    Ok(Box::new(RouterImpl {
        requests,
        shared: Arc::new(RouterShared {
            reminder_error: Default::default(),
            cleanup_errors: config
                .agents
                .iter()
                .filter(|a| a.inbox_retention_days > 0)
                .map(|a| (a.name.clone(), Arc::default()))
                .collect(),
            reminders,
            wx_replies: Default::default(),
            qq_replies: Default::default(),
            full_replies: Default::default(),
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
mod tests;
