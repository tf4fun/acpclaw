use super::*;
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
    let owners = match chat.channel {
        ChannelKind::Weixin => &config.channels.weixin.allow_from,
        ChannelKind::Qqbot => &config.channels.qqbot.allow_from,
    };
    chat.chat_type == ChatType::Dm
        && !peer.trim().is_empty()
        && owners
            .as_ref()
            .is_some_and(|ids| ids.iter().any(|id| id == peer))
}

pub(super) fn handle(shared: &RouterShared, message: &InboundMessage) -> bool {
    let text = message.text.trim();
    let allow = match text.split_whitespace().next() {
        Some("/approve") => true,
        Some("/deny") => false,
        _ => return false,
    };
    if message.attachments.is_empty()
        && eligible(&shared.config, &message.chat, &message.peer_id)
        && let Some((_, code)) = text.split_once(' ')
    {
        let mut pending = shared.approvals.lock().unwrap();
        if pending
            .get(code)
            .is_some_and(|entry| entry.chat == message.chat && entry.peer == message.peer_id)
            && let Some(entry) = pending.remove(code)
        {
            let _ = entry.answer.send(allow);
        }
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
        Box::pin(async move { request.ask(tool).await })
    }))
}

impl Request {
    pub(super) async fn ask(&self, tool: &str) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let (answer, rx) = oneshot::channel();
        let code = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.contains_key(&code) {
                return false;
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
        let text = format!("ACP 审批：{tool}（60 秒内回复）\n/approve {code}\n/deny {code}");
        if text.chars().count() > self.channel.max_chars().get() {
            return false;
        }
        let mut reply_context = self.base.clone();
        if let ReplyContext::Qqbot { msg_seq, .. } = &mut reply_context {
            *msg_seq = (self.sequence.fetch_add(1, Ordering::SeqCst) + 1) as u32;
        }
        let message = OutboundMessage {
            chat: self.chat.clone(),
            text,
            reply_context,
        };
        tokio::select! {
            biased;
            _=self.shutdown.cancelled()=>false,
            _=tokio::time::sleep_until(deadline)=>false,
            result=async{
                self.channel.send_chunk(message).await.is_ok() && rx.await.unwrap_or(false)
            }=>result && tokio::time::Instant::now()<deadline,
        }
    }
}
