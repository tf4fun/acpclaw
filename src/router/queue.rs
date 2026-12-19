use super::*;
use crate::types::ChatType;
use tokio::time::Instant;

struct Active {
    chat: ChatKey,
    peer: Option<String>,
    started: Instant,
}

pub(super) struct QueueHandle {
    task: tokio::task::AbortHandle,
    active: Option<Active>,
    waiting: VecDeque<Job>,
}

impl QueueHandle {
    pub(super) fn snapshot(&self) -> (bool, usize) {
        (self.active.is_some(), self.waiting.len())
    }
}

fn owned(job: &Job, chat: &ChatKey, peer: &str) -> bool {
    job.schedule.is_none() && job.chat == *chat && job.peer_id.as_deref() == Some(peer)
}

fn preview(kind: &JobKind) -> String {
    let text = match kind {
        JobKind::NewSession => return "/new".into(),
        JobKind::Model(None) => return "/model".into(),
        JobKind::Model(Some(id)) => return format!("/model {}", short(id)),
        JobKind::Prompt(text, _) => text,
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
) -> Option<String> {
    let command = msg.text.trim();
    if !msg.attachments.is_empty() || !matches!(command, "/queue" | "/clear") {
        return None;
    }
    if msg.chat.chat_type != ChatType::Dm {
        return Some("请在私聊中管理自己的队列。".into());
    }
    let mut queues = shared.lock_queues();
    let queue = queues.get_mut(key);
    if command == "/clear" {
        let removed = queue.map_or(0, |q| {
            let before = q.waiting.len();
            q.waiting.retain(|job| !owned(job, &msg.chat, &msg.peer_id));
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

pub(super) fn enqueue(
    shared: &Arc<RouterShared>,
    joinset: &mut JoinSet<()>,
    job: Job,
    shutdown: &CancellationToken,
) -> EnqueueOutcome {
    let mut queues = shared.lock_queues();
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
        });
    if queue.waiting.len() >= QUEUE_WAITING_CAPACITY + usize::from(queue.active.is_none()) {
        return EnqueueOutcome::Busy;
    }
    queue.waiting.push_back(job);
    EnqueueOutcome::Queued
}

async fn queue_loop(shared: Arc<RouterShared>, key: TurnKey, shutdown: CancellationToken) {
    while !shutdown.is_cancelled() {
        // Pickup, clear and retirement share one lock. No producer can append
        // between observing an empty FIFO and removing its consumer.
        let (job, started) = {
            let mut queues = shared.lock_queues();
            let Some(queue) = queues.get_mut(&key) else {
                return;
            };
            let Some(job) = queue.waiting.pop_front() else {
                queues.remove(&key);
                return;
            };
            let started = Instant::now();
            queue.active = Some(Active {
                chat: job.chat.clone(),
                peer: job.peer_id.clone(),
                started,
            });
            (job, started)
        };
        let status = job.schedule.clone();
        let outcome = run(&shared, job, started, &shutdown).await;
        if let Some(status) = status {
            status.finish(outcome);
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
