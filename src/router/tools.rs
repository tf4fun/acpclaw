//! Bind tool calls to a real prompt. Never infer a sender from a shared
//! session key, a tool argument, or the most recently active chat.
use super::*;
use crate::config::SessionScope;
use crate::mcp::{Action, Handler, Tool};
use crate::types::ChatType;

fn single(owners: Option<&[String]>) -> bool {
    matches!(owners,Some([id]) if id!="*" && !id.trim().is_empty())
}

fn trusted(config: &Config, scope: SessionScope, chat: &ChatKey, peer: &str) -> bool {
    let wx = &config.channels.weixin;
    let qq = &config.channels.qqbot;
    let owners = match chat.channel {
        ChannelKind::Qqbot => &qq.allow_from,
        ChannelKind::Weixin => &wx.allow_from,
    };
    let known = owners
        .as_ref()
        .is_some_and(|ids| ids.iter().any(|id| id != "*" && id == peer));
    known
        && (scope != SessionScope::Shared
            || ((!wx.enabled || single(wx.allow_from.as_deref()))
                && (!qq.enabled || single(qq.allow_from.as_deref()))))
}

struct Destination {
    agent: String,
    chat: ChatKey,
    peer: String,
    home: std::path::PathBuf,
    channel: Arc<dyn Channel>,
    base: ReplyContext,
    sequence: Arc<AtomicUsize>,
    requests: mpsc::Sender<reminders::Request>,
    writable: bool,
    lock: tokio::sync::Mutex<()>,
}

pub(super) fn handler(
    shared: &RouterShared,
    job: &Job,
    agent: &crate::config::AgentConfig,
    sequence: Arc<AtomicUsize>,
) -> Option<Handler> {
    if !agent.tools || job.schedule.is_some() {
        return None;
    }
    let peer = job.peer_id.as_ref()?;
    let dest = Arc::new(Destination {
        agent: agent.name.clone(),
        chat: job.chat.clone(),
        peer: peer.clone(),
        home: agent.home_dir.clone(),
        channel: job.channel.clone(),
        base: job.reply_base.clone(),
        sequence,
        requests: shared.reminders.clone(),
        writable: trusted(&shared.config, agent.session_scope, &job.chat, peer),
        lock: tokio::sync::Mutex::new(()),
    });
    Some(Arc::new(move |tool, end| {
        let dest = dest.clone();
        Box::pin(async move { dest.call(tool, end).await })
    }))
}

impl Destination {
    fn next(&self) -> ReplyContext {
        reply_context(
            &self.base,
            &self.chat,
            self.sequence.fetch_add(1, Ordering::SeqCst),
        )
    }

    async fn text(&self, text: String) -> Result<(), &'static str> {
        self.channel
            .send_chunk(OutboundMessage {
                chat: self.chat.clone(),
                reply_context: self.next(),
                text,
            })
            .await
            .map_err(|_| "Message delivery failed")
    }

    async fn call(&self, tool: Tool, end: CancellationToken) -> reminders::Answer {
        let _guard = self.lock.lock().await;
        if end.is_cancelled() {
            return Err("No active turn");
        }
        if !self.writable && !matches!(tool, Tool::Schedule(Action::List {})) {
            return Err(
                "Write access requires a named sender. Shared sessions require one owner on each enabled channel.",
            );
        }
        match tool {
            Tool::Schedule(action) => {
                if self.chat.chat_type != ChatType::Dm {
                    return Err("Schedules require a private chat");
                }
                let create = matches!(action, Action::Create { .. });
                let (reply, rx) = tokio::sync::oneshot::channel();
                self.requests
                    .try_send(reminders::Request {
                        reply,
                        tool: Some((action, end)),
                        receipt: create.then(|| (self.base.clone(), self.sequence.clone())),
                        agent: self.agent.clone(),
                        message: InboundMessage {
                            quote: None,
                            attachments: vec![],
                            chat: self.chat.clone(),
                            peer_id: self.peer.clone(),
                            msg_id: uuid::Uuid::new_v4().to_string(),
                            text: String::new(),
                            reply_context: None,
                        },
                    })
                    .map_err(|_| "Reminder store busy")?;
                rx.await
                    .map_err(|_| "Reminder store unavailable. Check /reminders before retrying.")?
            }
            Tool::SendFile { path, caption } => {
                if path.is_empty() || path.len() > 4096 || path.chars().any(char::is_control) {
                    return Err("Invalid file path");
                }
                if caption
                    .as_ref()
                    .is_some_and(|c| c.chars().count() > 512 || c.chars().any(char::is_control))
                {
                    return Err(
                        "Invalid caption: use a single line up to 512 characters without control characters",
                    );
                }
                let file = crate::media::MediaPath::new(&self.home, &path);
                let checked = file.clone();
                tokio::task::spawn_blocking(move || checked.open())
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .ok_or("Invalid or inaccessible workspace file")?;
                if let Some(text) = caption.filter(|c| !c.trim().is_empty()) {
                    self.text(text).await?;
                }
                self.channel
                    .send_media(self.chat.clone(), self.next(), file)
                    .await
                    .map_err(|_| "File delivery failed")?;
                Ok("File sent".into())
            }
        }
    }
}
