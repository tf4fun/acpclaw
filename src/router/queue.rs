use super::*;
use crate::types::ChatType;
use tokio::time::Instant;

const MAX_MESSAGES: usize = 8;
const MAX_BYTES: usize = 16 * 1024;
const MAX_FILES: usize = 8;

struct Active {
    downloading: Option<CancellationToken>,
    chat: ChatKey,
    peer: Option<String>,
    started: Instant,
}

pub(super) struct QueueHandle {
    task: tokio::task::AbortHandle,
    active: Option<Active>,
    waiting: VecDeque<Job>,
    changed: Arc<tokio::sync::Notify>,
}

impl QueueHandle {
    pub(super) fn snapshot(&self, message: &InboundMessage) -> (Option<Duration>, usize, bool) {
        let active = self.active.as_ref();
        let own = active.is_some_and(|a| {
            a.chat == message.chat && a.peer.as_ref().is_none_or(|p| p == &message.peer_id)
        });
        (active.map(|a| a.started.elapsed()), self.waiting.len(), own)
    }

    // Count original messages until pickup so /queue, /queue clear and the
    // capacity limit all see the same FIFO. No single input is truncated.
    fn batch(&self, wait_secs: u32) -> (usize, Option<Instant>) {
        let mut count = 0;
        let mut bytes = 0;
        let mut files = 0;
        let limit = self
            .waiting
            .front()
            .and_then(|j| j.wait_until)
            .map(|first| first + Duration::from_secs(2 * u64::from(wait_secs)));
        let mut files_only = true;
        for job in self.waiting.iter().take(MAX_MESSAGES) {
            let JobKind::Prompt(parts) = &job.kind else {
                break;
            };
            bytes += parts[0].text.len() + usize::from(count > 0);
            files += parts[0].attachments.len();
            if count > 0 && (bytes > MAX_BYTES || files > MAX_FILES) {
                break;
            }
            count += 1;
            // Once a caption arrives there is no more waiting, even when
            // another image is already queued behind it.
            files_only &= job.wait_until.is_some();
            if job.end_batch {
                break;
            }
        }
        let deadline = limit
            .filter(|_| files_only)
            .and_then(|cap| self.waiting[count - 1].wait_until.map(|last| last.min(cap)));
        (count, deadline)
    }

    fn pickup(&mut self, now: Instant, wait_secs: u32) -> Result<Job, Instant> {
        let (count, deadline) = self.batch(wait_secs);
        if count == self.waiting.len()
            && count < MAX_MESSAGES
            && let Some(until) = deadline
            && until > now
        {
            return Err(until);
        }
        let mut job = self.waiting.pop_front().unwrap();
        if let JobKind::Prompt(parts) = &mut job.kind {
            for _ in 1..count {
                let next = self.waiting.pop_front().unwrap();
                let JobKind::Prompt(more) = next.kind else {
                    unreachable!()
                };
                parts.extend(more);
                job.reply_base = next.reply_base;
            }
        }
        Ok(job)
    }
}

// Local commands bypass the FIFO, but still separate the messages on
// either side. Looking at a queue must not start a pending download.
pub(super) fn boundary(shared: &RouterShared, key: &TurnKey) {
    if let Some(job) = shared
        .lock_queues()
        .get_mut(key)
        .and_then(|q| q.waiting.back_mut())
    {
        job.end_batch = true;
    }
}

pub(super) fn stop_before_prompt(
    shared: &RouterShared,
    key: &TurnKey,
    msg: &InboundMessage,
) -> Option<String> {
    let mut queues = shared.lock_queues();
    let q = queues.get_mut(key)?;
    if let Some(active) = &q.active {
        let token = active.downloading.as_ref()?;
        token.cancel();
        return Some("cancelled current turn".into());
    }
    // The timeout and this removal contend for the same queue lock. A
    // successful stop cannot leave any of the acknowledged inputs behind.
    let (count, deadline) = q.batch(shared.config.attachment_wait_secs);
    if deadline.is_some() && owned(&q.waiting[0], &msg.chat, &msg.peer_id) {
        q.waiting.drain(..count);
        q.changed.notify_one();
        return Some(format!("已取消 {count} 条等待文字的附件消息。"));
    }
    Some("nothing to cancel".into())
}

// The worker has no turn yet during download. Serialize the handoff with
// /stop so that an acknowledged cancellation cannot reach session/prompt.
pub(super) async fn download(
    shared: &RouterShared,
    key: &TurnKey,
    work: impl Future<Output = ()>,
) -> bool {
    let Some(stop) = shared
        .lock_queues()
        .get(key)
        .and_then(|q| q.active.as_ref()?.downloading.clone())
    else {
        return false;
    };
    let result = stop.run_until_cancelled(work).await;
    let mut queues = shared.lock_queues();
    let Some(active) = queues.get_mut(key).and_then(|q| q.active.as_mut()) else {
        return false;
    };
    active.downloading = None;
    result.is_some() && !stop.is_cancelled()
}

fn owned(job: &Job, chat: &ChatKey, peer: &str) -> bool {
    job.schedule.is_none() && job.chat == *chat && job.peer_id.as_deref() == Some(peer)
}

fn preview(kind: &JobKind) -> String {
    let text = match kind {
        JobKind::NewSession => return "/new".into(),
        JobKind::Resume(None) => return "/resume".into(),
        JobKind::Resume(Some(n)) => return format!("/resume {n}"),
        JobKind::Model(None) => return "/model".into(),
        JobKind::Model(Some(id)) => return format!("/model {}", short(id)),
        JobKind::Prompt(parts) => &parts[0].text,
    };
    let summary = short(text);
    if summary.trim().is_empty() {
        "[附件]".into()
    } else {
        summary
    }
}

fn short(text: &str) -> String {
    let mut chars = text.chars().map(|c| if c.is_control() { ' ' } else { c });
    let mut line: String = chars.by_ref().take(40).collect();
    if chars.next().is_some() {
        line.push('…');
    }
    line
}

pub(super) fn command(
    shared: &RouterShared,
    key: &TurnKey,
    msg: &InboundMessage,
    args: &str,
) -> Option<String> {
    if msg.chat.chat_type != ChatType::Dm {
        return Some("请在私聊中管理自己的队列。".into());
    }
    let (verb, rest) = word(args);
    match verb.to_ascii_lowercase().as_str() {
        "steer" | "steering" | "followup" | "follow-ups" | "followups" | "collect" | "coalesce"
        | "interrupt" | "interrupts" | "abort" | "backlog" | "default" | "reset" | "edit"
        | "move" | "queue" | "queued" | "steer+backlog" | "steer-backlog" | "steer_backlog" => {
            return Some("不支持这种队列操作。可用 /queue 查看待办。".into());
        }
        "rm" if verb == "rm" && rest.bytes().all(|c| c.is_ascii_digit()) => {}
        "rm" => return Some("用法：/queue rm 编号。".into()),
        "" | "list" | "clear" if matches!(args, "" | "list" | "clear") => {}
        "list" | "clear" => return Some("用法：/queue list 或 /queue clear。".into()),
        arg if arg
            .split_once([':', '='])
            .is_some_and(|(k, _)| matches!(k, "cap" | "drop" | "debounce")) =>
        {
            return Some("不支持修改队列参数。".into());
        }
        _ => return None,
    }
    let mut queues = shared.lock_queues();
    let queue = queues.get_mut(key);
    if verb == "rm" {
        let removed = queue.and_then(|q| {
            let n = rest.parse::<usize>().ok()?.checked_sub(1)?;
            let (i, _) = q
                .waiting
                .iter()
                .enumerate()
                .filter(|(_, j)| owned(j, &msg.chat, &msg.peer_id))
                .nth(n)?;
            let job = q.waiting.remove(i)?;
            if i > 0 && job.end_batch {
                q.waiting[i - 1].end_batch = true;
            }
            q.changed.notify_one();
            Some(format!("已移除第 {} 条排队任务。", n + 1))
        });
        return Some(
            removed.unwrap_or_else(|| "编号无效。用 /queue 查看后发送 /queue rm 编号。".into()),
        );
    }
    if args == "clear" {
        let removed = queue.map_or(0, |q| {
            let before = q.waiting.len();
            q.waiting.retain(|job| !owned(job, &msg.chat, &msg.peer_id));
            q.changed.notify_one();
            before - q.waiting.len()
        });
        return Some(format!("已清理 {removed} 条排队任务。"));
    }
    let active = queue
        .as_ref()
        .and_then(|q| q.active.as_ref())
        .filter(|a| a.chat == msg.chat && a.peer.as_ref() == Some(&msg.peer_id));
    let mut text = match active {
        Some(a) => format!("已运行 {} 秒", a.started.elapsed().as_secs()),
        None => "你没有正在运行的任务".into(),
    };
    let jobs = queue
        .iter()
        .flat_map(|q| &q.waiting)
        .filter(|job| owned(job, &msg.chat, &msg.peer_id));
    let count = jobs.clone().count();
    text.push_str(&format!("，排队 {count} 条"));
    for (i, job) in jobs.take(5).enumerate() {
        text.push_str(&format!("\n{}. {}", i + 1, preview(&job.kind)));
    }
    Some(text)
}

fn revoked(job: &Job) -> bool {
    job.schedule
        .as_ref()
        .and_then(|run| run.reminder.as_ref())
        .is_some_and(|r| r.cancelled.is_cancelled())
}

// Serialize /cancel with both enqueue and pickup. A due task may still be
// in the event channel, so the enqueue side checks the token as well.
pub(super) fn revoke(shared: &RouterShared, token: &CancellationToken) {
    let mut queues = shared.lock_queues();
    token.cancel();
    for queue in queues.values_mut() {
        queue.waiting.retain(|job| !revoked(job));
    }
}

pub(super) fn enqueue(
    shared: &Arc<RouterShared>,
    joinset: &mut JoinSet<()>,
    mut job: Job,
    shutdown: &CancellationToken,
) -> EnqueueOutcome {
    let mut queues = shared.lock_queues();
    if revoked(&job) {
        return EnqueueOutcome::Cancelled;
    }
    // A panic can leave a stale entry. Normally the consumer removes itself.
    if queues.get(&job.turn).is_some_and(|q| q.task.is_finished()) {
        queues.remove(&job.turn);
    }
    let queue = queues
        .entry(job.turn.clone())
        .or_insert_with(|| QueueHandle {
            task: joinset.spawn(queue_loop(
                shared.clone(),
                job.turn.clone(),
                shutdown.clone(),
            )),
            active: None,
            waiting: VecDeque::new(),
            changed: Default::default(),
        });
    // Seal the previous message on a change of owner or a FIFO command.
    // This boundary must survive clearing a different chat or revoking a job.
    if let Some(prev) = queue.waiting.back_mut() {
        prev.end_batch |= job.end_batch || prev.chat != job.chat || prev.peer_id != job.peer_id;
    } else if queue.active.is_none() && job.wait_until.is_none() {
        // An idle text never depends on when the consumer is first polled.
        job.end_batch = true;
    }
    let starting = queue.active.is_none()
        && queue
            .waiting
            .front()
            .is_some_and(|j| j.wait_until.is_none());
    if queue.waiting.len() >= QUEUE_WAITING_CAPACITY + usize::from(starting) {
        if let Some(run) = job.schedule
            && let Some(done) = run.done
        {
            let _ = done.send("busy");
        }
        return EnqueueOutcome::Busy;
    }
    queue.waiting.push_back(job);
    queue.changed.notify_one();
    EnqueueOutcome::Queued
}

async fn queue_loop(shared: Arc<RouterShared>, key: TurnKey, shutdown: CancellationToken) {
    while !shutdown.is_cancelled() {
        // Pickup, clear and retirement share one lock. No producer can append
        // between observing an empty FIFO and removing its consumer.
        let pickup = {
            let mut queues = shared.lock_queues();
            let Some(queue) = queues.get_mut(&key) else {
                return;
            };
            if queue.waiting.is_empty() {
                queues.remove(&key);
                return;
            }
            queue.active = None;
            let started = Instant::now();
            match queue.pickup(started, shared.config.attachment_wait_secs) {
                Ok(job) => {
                    queue.active = Some(Active {
                        downloading: job.has_files().then(|| shutdown.child_token()),
                        chat: job.chat.clone(),
                        peer: job.peer_id.clone(),
                        started,
                    });
                    Ok((job, started))
                }
                Err(until) => Err((until, queue.changed.clone())),
            }
        };
        let (mut job, started) = match pickup {
            Ok(ready) => ready,
            Err((until, changed)) => {
                tokio::select! {
                    _=shutdown.cancelled()=>return,
                    _=tokio::time::sleep_until(until)=>{},
                    _=changed.notified()=>{},
                }
                continue;
            }
        };
        let done = job.schedule.as_mut().and_then(|s| s.done.take());
        let outcome = run(&shared, job, started, &shutdown).await;
        if let Some(done) = done {
            let _ = done.send(outcome);
        }
    }
}

async fn run(
    shared: &Arc<RouterShared>,
    job: Job,
    started: Instant,
    shutdown: &CancellationToken,
) -> &'static str {
    let Some(peer) = job.peer_id.clone().filter(|_| {
        job.chat.chat_type == ChatType::Dm
            && job.schedule.is_none()
            && matches!(job.kind, JobKind::Prompt(..))
    }) else {
        return execute_job(shared, job, shutdown).await;
    };
    let key = job.turn.clone();
    let chat = job.chat.clone();
    let channel = job.channel.clone();
    let progress = async {
        tokio::time::sleep_until(started + Duration::from_secs(60)).await;
        // The prompt may already have finished while its reply is in transit.
        if !shared
            .workers
            .worker(&key.agent)
            .is_some_and(|w| w.status(&chat).prompting)
        {
            return;
        }
        let waiting = shared.lock_queues().get(&key).map_or(0, |q| {
            q.waiting
                .iter()
                .filter(|job| owned(job, &chat, &peer))
                .count()
        });
        let text = format!(
            "已运行 {} 秒，排队 {waiting} 条。发送 /stop 可停止当前任务。",
            started.elapsed().as_secs()
        );
        let send = deliver_text(&channel, &chat, &ReplyContext::Proactive, &text, shutdown);
        let _ = tokio::time::timeout(Duration::from_secs(5), send).await;
    };
    // Completion wins ties and drops even an in-flight progress send.
    let execution = execute_job(shared, job, shutdown);
    tokio::pin!(execution);
    tokio::select! {
        biased;
        result = &mut execution => result,
        () = progress => execution.await,
    }
}
