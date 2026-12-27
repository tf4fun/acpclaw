mod approvals;
mod outbox;

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::acp::{TurnResult, WorkerPhase, WorkerPool};
use crate::channels::Channel;
use crate::config::{Config, ReplyMode};
use crate::scheduler;
use crate::types::{
    ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext, SlashCommand,
    TurnKey,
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
    Ok(routed_agent(config, &message.chat, &message.peer_id)
        .map(|agent| turn_key(config, agent, &message.chat)))
}

fn routed_agent<'a>(config: &'a Config, chat: &ChatKey, peer: &str) -> Option<&'a str> {
    let mut by_peer = None;
    for agent in &config.agents {
        for route in &agent.routes {
            if route.channel != chat.channel {
                continue;
            }
            if route.chat_id.as_deref() == Some(&chat.chat_id) {
                return Some(&agent.name);
            }
            if route.peer_id.as_deref() == Some(peer) {
                by_peer.get_or_insert(agent.name.as_str());
            }
        }
    }
    let channel_default = match chat.channel {
        ChannelKind::Weixin => &config.channels.weixin.default_agent,
        ChannelKind::Qqbot => &config.channels.qqbot.default_agent,
    };
    by_peer
        .or(channel_default.as_deref())
        .or(config.default_agent.as_deref())
}

fn turn_key(config: &Config, agent: &str, chat: &ChatKey) -> TurnKey {
    let scope = config
        .agent(agent)
        .map(|a| a.session_scope)
        .unwrap_or_default();
    TurnKey {
        agent: agent.into(),
        chat: scope.key(chat.clone()),
    }
}

const HELP: &str = "/help 查看命令
/whoami 私聊查看自己的发送者 ID
/status 通道、排队数、计划和用量
/stop 停止当前请求，保留排队消息
/full 查看最近省略的全文
/verbose [on|off] 查看或切换过程输出
/new 排队开启新会话
/model 查看当前和可用模型
/model <id> 切换模型，reset 恢复默认
/jobs 查看定时任务

以下命令仅限私聊
/resume [编号] 列出或恢复最近的会话（非共享）
/queue 查看我的待办，加文字可排队
/queue clear 清空待办，/queue rm 编号 移除一条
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

fn word(s: &str) -> (&str, &str) {
    let (first, rest) = s.split_once(char::is_whitespace).unwrap_or((s, ""));
    (first, rest.trim_start())
}

pub fn parse_command(text: &str) -> Option<SlashCommand> {
    use SlashCommand::*;
    Some(match word(text.trim()) {
        ("/help" | "/commands", "") => Help,
        ("/whoami" | "/id", "") => Whoami,
        ("/new" | "/reset", "") => New,
        ("/new" | "/reset", _) => Usage("用法：单独发送 /new 开启新会话，再发送文字。"),
        ("/resume" | "/sessions", "") => Resume(None),
        ("/resume" | "/sessions", n) => match n.parse() {
            Ok(i @ 1..=5) if n.len() == 1 => Resume(Some(i)),
            _ => Usage("用法：/resume 查看会话，/resume 编号 恢复其中一个。"),
        },
        ("/stop", "") => Stop,
        ("/status", "") => Status,
        ("/jobs" | "/cron", "" | "list") => Jobs,
        ("/jobs" | "/cron", _) => Usage("只支持用 /jobs 查看定时任务，不支持其他操作。"),
        ("/full", "") => Full,
        ("/model" | "/models", "") => Model(None),
        ("/model" | "/models", id) => Model(Some(id.into())),
        ("/verbose" | "/v", arg) => Verbose(arg.into()),
        ("/queue" | "/q", arg) => Queue(arg.into()),
        ("/clear", _) => Usage("没有清除任何内容。私聊清空排队用 /queue clear，新会话用 /new。"),
        _ => return None,
    })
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

type DedupKey = (ChannelKind, Arc<str>);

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

    fn evict_oldest(&mut self) {
        let (key, inserted) = self.order.pop_front().unwrap();
        if self.entries.get(&key) == Some(&inserted) {
            self.entries.remove(&key);
        }
    }

    /// The index and expiry queue share the complete platform ID.
    fn seen(&mut self, key: DedupKey, now: Instant) -> bool {
        let ttl = self.ttl;
        let expired = |at| now.checked_duration_since(at).is_some_and(|age| age >= ttl);
        while self.order.front().is_some_and(|&(_, at)| expired(at)) {
            self.evict_oldest();
        }
        if let Some(&at) = self.entries.get(&key) {
            if !expired(at) {
                return true;
            }
            self.entries.remove(&key);
        }
        // Every live entry has a queue item, possibly after some stale ones.
        while self.entries.len() >= self.capacity {
            self.evict_oldest();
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

struct PromptPart {
    text: String,
    // The entire text is a prefix for quote-only messages.
    quote_bytes: usize,
    attachments: Vec<crate::types::InboundAttachment>,
}

enum JobKind {
    Prompt(Vec<PromptPart>),
    Model(Option<String>),
    Resume(Option<usize>),
    NewSession,
}

struct Job {
    end_batch: bool,
    wait_until: Option<tokio::time::Instant>,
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

impl Job {
    fn has_files(&self) -> bool {
        matches!(&self.kind, JobKind::Prompt(parts) if parts.iter().any(|p| !p.attachments.is_empty()))
    }
}

struct RouterShared {
    reminder_error: std::sync::atomic::AtomicBool,
    cleanup_errors: HashMap<String, Arc<std::sync::atomic::AtomicBool>>,
    reminders: mpsc::Sender<reminders::Request>,
    wx_replies: local::Replies,
    qq_replies: local::Replies,
    full_replies: local::FullReplies,
    reply_modes: Mutex<HashMap<ChatKey, ReplyMode>>,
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
}

enum EnqueueOutcome {
    Queued,
    Cancelled,
    Busy,
}

fn reply_base_for(message: &InboundMessage) -> ReplyContext {
    match message.chat.channel {
        ChannelKind::Weixin => ReplyContext::Weixin {
            run_id: None,
            context_token: match &message.reply_context {
                Some(ReplyContext::Weixin { context_token, .. }) => context_token.clone(),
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
            ChatType::Dm => 4,
            ChatType::Group => 5,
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
    chat: &ChatKey,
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
    let mut base = job.reply_base.clone();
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
    let command: BoxFuture<'_, Result<String>> = match job.kind {
        JobKind::Prompt(ref parts) => {
            let Some(agent) = shared.config.agent(&job.turn.agent) else {
                return "unavailable";
            };
            let mut prompt = String::new();
            let (mut body, mut quote) = (None, None);
            let mut images = Vec::new();
            let mut missing = 0usize;
            let save = async {
                for part in parts {
                    if !part.text.is_empty() {
                        if !prompt.is_empty() {
                            prompt.push('\n');
                        }
                        // Pick across the original messages, before adding generated file paths.
                        if !part.text[part.quote_bytes..].trim().is_empty() {
                            body.get_or_insert(prompt.len() + part.quote_bytes);
                        } else if part.quote_bytes > 0 {
                            quote.get_or_insert(prompt.len());
                        }
                        prompt.push_str(&part.text);
                    }
                    for attachment in &part.attachments {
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
                }
            };
            if job.has_files() {
                if !queue::download(shared, &job.turn, save).await {
                    return "cancelled";
                }
            } else {
                save.await;
            }
            // Start typing first, but a slow IM endpoint must not delay
            // registering the prompt for /stop.
            let typing_slot = job.schedule.is_none() && channel.typing_uses_reply(&chat);
            let sequence = Arc::new(AtomicUsize::new(usize::from(typing_slot)));
            let approval = approvals::callback(shared, &job, sequence.clone(), shutdown);
            let (progress, send) = if job.schedule.is_none() && chat.chat_type == ChatType::Dm {
                channel.tool_progress(&chat, &mut base).unzip()
            } else {
                (None, None)
            };
            let context = crate::acp::PromptContext {
                title_start: body.or(quote).unwrap_or(prompt.len()),
                shutdown: shutdown.clone(),
                progress,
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
                let prompt = async {
                    let mut request = worker.prompt_with_context(job.chat.clone(), prompt, context);
                    if let Some(progress) = send {
                        tokio::select! {
                            biased;
                            result = &mut request => return result,
                            _ = progress => {}
                        }
                    }
                    request.await
                };
                let turn = async {
                    if shutdown.is_cancelled() {
                        return Ok(TurnResult::Cancelled);
                    }
                    tokio::join!(biased; typing(&job,true), prompt).1
                };
                tokio::pin!(turn);
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        // A completed turn can still be waiting for the session
                        // writer after it stops accepting /stop.
                        let _ = worker.cancel(chat.clone()).await;
                        let _ = turn.await;
                        None
                    },
                    result = &mut turn => Some(result),
                    _ = refresh_typing(&job), if job.schedule.is_none() && chat.channel==ChannelKind::Weixin => unreachable!(),
                    _ = tokio::time::sleep(job.schedule.as_ref().map_or(Duration::ZERO, |run| run.timeout)), if job.schedule.is_some() => {
                        // Keep the FIFO occupied until the worker cancels or retires the generation.
                        let _=worker.cancel(job.chat.clone()).await;
                        let _=turn.await;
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
            let mode = shared
                .reply_modes
                .lock()
                .unwrap()
                .get(&chat)
                .copied()
                .unwrap_or(agent.reply_mode);
            if !partial && mode == ReplyMode::Final {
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
            return if partial { "failed" } else { "ok" };
        }
        JobKind::Resume(n) => worker.resume(job.turn.chat, n, shared.config.reminder_zone()),
        JobKind::Model(id) => Box::pin(async {
            let setting = id.is_some();
            let info = worker.model(job.turn.chat, id).await.context("error")?;
            Ok(if setting {
                format!("model set to {}", info.current)
            } else {
                format!(
                    "current model: {}\navailable: {}",
                    info.current,
                    info.choices.join(", ")
                )
            })
        }),
        JobKind::NewSession => Box::pin(async {
            let reset = worker
                .reset_session(job.turn.chat)
                .await
                .context("error: failed to start new session")?;
            let mut text = format!("new session started: {}", reset.session_id);
            if reset.memory_failed {
                text.push_str("\n旧会话记忆未保存或无法确认，请检查权限配置和日志。");
            }
            Ok(text)
        }),
    };
    let result = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return "cancelled",
        result = command => result,
    };
    let text = match result {
        Ok(text) => text,
        Err(error) if error.is::<crate::acp::TurnCancelled>() => return "cancelled",
        Err(error) => format!("{error:#}"),
    };
    let _order = shared.replies(chat.channel).reserve(&chat).await;
    let text = with_notices(text, 0);
    shared
        .replies(chat.channel)
        .record(deliver_text(&channel, &chat, &base, &text, shutdown).await);
    "ok"
}

fn channel_allows(config: &Config, kind: ChannelKind, peer_id: &str) -> bool {
    crate::config::admits(config.channels.allow_from(kind), peer_id)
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
    let (elapsed, waiting, own) = shared
        .lock_queues()
        .get(turn)
        .map(|q| q.snapshot(message))
        .unwrap_or_default();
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
    let missing = || "-".to_owned();
    let mut active = elapsed.is_some();
    let (phase, pid, uptime, session) = if let Some(worker) = shared.workers.worker(&turn.agent) {
        let status = worker.status(&turn.chat);
        active |= status.prompting;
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
        (
            phase_name(status.phase),
            status.pid.map_or_else(missing, |pid| pid.to_string()),
            status.uptime.map_or_else(missing, |t| format!("{t:?}")),
            status.session_id.map_or_else(missing, |id| id.to_string()),
        )
    } else {
        ("unavailable", missing(), missing(), missing())
    };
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
    message: &InboundMessage,
    shutdown: &CancellationToken,
) -> Option<String> {
    if let Some(reply) = queue::stop_before_prompt(shared, turn, message) {
        return Some(reply);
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
                    end_batch: true,
                    wait_until: None,
                    peer_id: None,
                    turn: turn_key(&shared.config, &agent, &deliver),
                    chat: deliver,
                    schedule: Some(run),
                    kind: JobKind::Prompt(vec![PromptPart {
                        text: prompt,
                        quote_bytes: 0,
                        attachments: vec![],
                    }]),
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
    mut message: InboundMessage,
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
        (message.chat.channel, message.msg_id.as_str().into()),
        Instant::now(),
    ) {
        tracing::debug!(
            channel = ?message.chat.channel,
            "dropping duplicate inbound message"
        );
        return;
    }

    let Ok(Some(turn)) = route(&shared.config, &message) else {
        tracing::debug!(channel = ?message.chat.channel, "dropping unmatched inbound message");
        return;
    };

    let slash = message.text.trim_start().starts_with('/');
    if slash {
        queue::boundary(shared, &turn);
        if approvals::handle(shared, &message, joinset, shutdown) {
            return;
        }
    }
    let wait = shared.config.attachment_wait_secs;
    let wait_until =
        (wait > 0 && !message.attachments.is_empty() && message.text.trim().is_empty())
            .then(|| tokio::time::Instant::now() + Duration::from_secs(wait.into()));
    let base = reply_base_for(&message);
    let command = if message.attachments.is_empty() {
        parse_command(&message.text)
    } else {
        None
    };
    if let Some(request) = recall::request(&shared.config, &message) {
        let scan = request.and_then(|query| recall::start(&shared.config, &turn.agent, query));
        return shared.reply_when(joinset, shutdown, message.chat, base, async move {
            match scan {
                Err(text) => text.into(),
                Ok(scan) => scan.await.unwrap_or_else(|_| "本地检索失败。".into()),
            }
        });
    }
    if message.attachments.is_empty() && reminders::matches(&message.text) {
        let requests = shared.reminders.clone();
        return shared.reply_when(joinset, shutdown, message.chat.clone(), base, async move {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let _ = requests.try_send(reminders::Request {
                tool: None,
                receipt: None,
                message,
                agent: turn.agent,
                reply,
            });
            rx.await
                .unwrap_or(Err("提醒暂不可用，请稍后再试。"))
                .unwrap_or_else(String::from)
        });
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
    let mut reply = |text: String| shared.local_reply(joinset, &message, shutdown, text);
    let kind = match command {
        // Local commands bypass the FIFO while a turn is in flight.
        Some(SlashCommand::Usage(text)) => return reply(text.into()),
        Some(SlashCommand::Verbose(arg)) => {
            return reply(shared.verbose(&turn.agent, &message.chat, &arg).into());
        }
        Some(SlashCommand::Help) => {
            return reply(HELP.replace("{timezone}", shared.config.reminder_zone()));
        }
        Some(SlashCommand::Whoami) => {
            // Shared sessions use a synthetic group key, never the sender's identity.
            return reply(match message.chat.chat_type {
                ChatType::Dm => message.peer_id.clone(),
                ChatType::Group => "请私聊发送 /whoami 查看自己的 ID。".into(),
            });
        }
        Some(SlashCommand::Stop) => {
            if let Some(text) = handle_stop(shared, &turn, &message, shutdown).await {
                reply(text);
            }
            return;
        }
        Some(SlashCommand::Status) => return reply(status_text(shared, &turn, &message)),
        Some(SlashCommand::Full) => {
            let state = shared.clone();
            return shared.reply_when(joinset, shutdown, message.chat.clone(), base, async move {
                state.full_replies.get(&message.chat).unwrap_or_else(|| {
                    "没有可查看的全文。这里只保留最近一条省略过内容的回复，重启后清空，更早的请查看 conversations 目录。".into()
                })
            });
        }
        Some(SlashCommand::Jobs) => {
            let mut lines = Vec::new();
            for (job, status) in shared.config.schedules.iter().zip(&shared.statuses) {
                let name = crate::acp::clean_summary(&job.name);
                lines.push(format!("{name} ({}): {}", job.agent, status.describe()));
            }
            return reply(if lines.is_empty() {
                "no scheduled jobs".into()
            } else {
                lines.join("\n")
            });
        }
        // Session commands are FIFO barriers.
        Some(SlashCommand::Resume(n)) => {
            if turn.chat.chat_type != ChatType::Dm || turn.chat.chat_id != message.peer_id {
                return reply("/resume 仅限独立私聊，群聊和共享会话不支持。".into());
            }
            JobKind::Resume(n)
        }
        Some(SlashCommand::New) => JobKind::NewSession,
        Some(SlashCommand::Model(id)) => JobKind::Model(id),
        prompt @ (Some(SlashCommand::Queue(_)) | None) => {
            if let Some(SlashCommand::Queue(args)) = prompt {
                if let Some(text) = queue::command(shared, &turn, &message, &args) {
                    return reply(text);
                }
                // Explicitly queued text is data, never a second command.
                message.text = args;
            }
            let (quote_bytes, text) = match message.quote {
                Some(quote) if message.text.trim().is_empty() => (quote.len(), quote),
                Some(quote) => (quote.len() + 1, format!("{quote}\n{}", message.text)),
                None => (0, message.text),
            };
            JobKind::Prompt(vec![PromptPart {
                text,
                quote_bytes,
                attachments: message.attachments,
            }])
        }
    };
    let job = Job {
        end_batch: slash,
        wait_until,
        peer_id: Some(message.peer_id),
        turn: turn.clone(),
        chat: message.chat.clone(),
        schedule: None,
        kind,
        reply_base: base.clone(),
        channel,
    };
    if matches!(
        enqueue(shared, joinset, job, shutdown),
        EnqueueOutcome::Busy
    ) {
        let text = format!(
            "busy: queue full for agent `{}`; message dropped, please retry later",
            turn.agent
        );
        shared.reply_when(
            joinset,
            shutdown,
            message.chat,
            base,
            std::future::ready(text),
        );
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
            reply_modes: Default::default(),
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
