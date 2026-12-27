use super::*;
use crate::acp::{ApprovalDecision, ApprovalDetails};
use crate::types::ChatType;
use tokio::sync::oneshot;

pub(super) struct Entry {
    chat: ChatKey,
    peer: String,
    answer: oneshot::Sender<bool>,
}
pub(super) type Pending = Mutex<HashMap<String, Entry>>;

struct Registration<'a>(&'a Pending, String);
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

fn eligible(config: &Config, chat: &ChatKey, peer: &str) -> bool {
    chat.chat_type == ChatType::Dm
        && !peer.trim().is_empty()
        && config
            .channels
            .allow_from(chat.channel)
            .is_some_and(|ids| ids.iter().any(|id| id != "*" && id == peer))
}

pub(super) fn handle(
    shared: &RouterShared,
    message: &InboundMessage,
    tasks: &mut JoinSet<()>,
    shutdown: &CancellationToken,
) -> bool {
    let text = message.text.trim();
    let (command, args) = word(text);
    if !matches!(command, "/approve" | "/deny") {
        return false;
    }
    if !message.attachments.is_empty() || !eligible(&shared.config, &message.chat, &message.peer_id)
    {
        return true;
    }
    let (code, decision) = word(args);
    if args
        .split_whitespace()
        .any(|s| matches!(s, "allow-always" | "session" | "always"))
    {
        shared.local_reply(
            tasks,
            message,
            shutdown,
            "不提供永久授权或会话授权。请用 /approve CODE 仅批准本次操作。",
        );
        return true;
    }
    let allow = match (command, decision) {
        ("/approve", "" | "allow-once") => Some(true),
        ("/deny", "") | ("/approve", "deny") => Some(false),
        _ => None,
    };
    let Some(allow) = allow.filter(|_| {
        !matches!(code, "" | "allow-once" | "deny")
            && !text.contains(['\r', '\n', '\u{2028}', '\u{2029}'])
    }) else {
        shared.local_reply(
            tasks,
            message,
            shutdown,
            "用法：/approve CODE 或 /deny CODE，请填写本次审批的验证码。",
        );
        return true;
    };
    let mut pending = shared.approvals.lock().unwrap();
    if pending
        .get(code)
        .is_some_and(|entry| entry.chat == message.chat && entry.peer == message.peer_id)
        && let Some(entry) = pending.remove(code)
    {
        let _ = entry.answer.send(allow);
    }
    true
}

pub(super) struct Request {
    pub(super) pending: Arc<Pending>,
    pub(super) channel: Arc<dyn Channel>,
    pub(super) chat: ChatKey,
    pub(super) peer: String,
    pub(super) base: ReplyContext,
    pub(super) sequence: Arc<AtomicUsize>,
    pub(super) shutdown: CancellationToken,
}

pub(super) fn callback(
    shared: &RouterShared,
    job: &Job,
    sequence: Arc<AtomicUsize>,
    shutdown: &CancellationToken,
) -> Option<crate::acp::Approval> {
    let peer = job.peer_id.as_ref()?;
    if job.schedule.is_some() || !eligible(&shared.config, &job.chat, peer) {
        return None;
    }
    let request = Arc::new(Request {
        pending: shared.approvals.clone(),
        channel: job.channel.clone(),
        chat: job.chat.clone(),
        peer: peer.clone(),
        base: job.reply_base.clone(),
        sequence,
        shutdown: shutdown.clone(),
    });
    Some(Arc::new(move |tool| {
        let request = request.clone();
        Box::pin(async move { request.ask(&tool).await })
    }))
}

impl Request {
    pub(super) async fn ask(&self, tool: &ApprovalDetails) -> ApprovalDecision {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let (answer, rx) = oneshot::channel();
        let code = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.contains_key(&code) {
                return ApprovalDecision::Cancelled;
            }
            pending.insert(
                code.clone(),
                Entry {
                    peer: self.peer.clone(),
                    chat: self.chat.clone(),
                    answer,
                },
            );
        }
        let _registration = Registration(&self.pending, code.clone());
        let prefix = format!("ACP 审批：{}（60 秒内回复）\n操作详情｜", tool.kind);
        let suffix = format!("\n/approve {code}\n/deny {code}");
        let available = self
            .channel
            .max_chars()
            .get()
            .min(400)
            .saturating_sub(prefix.chars().count() + suffix.chars().count());
        let Some(details) = tool.description(available) else {
            return ApprovalDecision::Cancelled;
        };
        let text = format!("{prefix}{details}{suffix}");
        let reply_context = reply_context(
            &self.base,
            &self.chat,
            self.sequence.fetch_add(1, Ordering::SeqCst),
        );
        let message = OutboundMessage {
            chat: self.chat.clone(),
            text,
            reply_context,
        };
        tokio::select! {
            biased;
            _=self.shutdown.cancelled()=>ApprovalDecision::Cancelled,
            _=tokio::time::sleep_until(deadline)=>ApprovalDecision::Cancelled,
            result=async{
                self.channel.send_chunk(message).await.ok()?;
                rx.await.ok()
            }=>match result {
                Some(_) if tokio::time::Instant::now()>=deadline=>ApprovalDecision::Cancelled,
                Some(true)=>ApprovalDecision::Allow,
                Some(false)=>ApprovalDecision::Deny,
                None=>ApprovalDecision::Cancelled,
            },
        }
    }
}
