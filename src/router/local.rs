//! Order ready replies by chat without holding up the ingress loop.
//! Each channel has its own budget so a stalled endpoint cannot starve the other.
use super::*;
use tokio::sync::{Semaphore, oneshot};

pub(super) struct Replies {
    tails: Mutex<HashMap<ChatKey, oneshot::Receiver<()>>>,
    failures: Arc<AtomicUsize>,
    pending: Arc<Semaphore>,
    active: Arc<Semaphore>,
}

impl Default for Replies {
    fn default() -> Self {
        Self {
            tails: Mutex::default(),
            failures: Arc::default(),
            pending: Arc::new(Semaphore::new(128)),
            active: Arc::new(Semaphore::new(8)),
        }
    }
}

impl Replies {
    // Reserve synchronously, before spawning. A dropped sender wakes its successor.
    pub(super) fn reserve(
        &self,
        chat: &ChatKey,
    ) -> impl Future<Output = oneshot::Sender<()>> + use<> {
        let (done, next) = oneshot::channel();
        let mut tails = self.tails.lock().unwrap();
        tails.retain(|_, rx| matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let previous = tails.insert(chat.clone(), next);
        async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            done
        }
    }

    pub(super) fn failures(&self) -> usize {
        self.failures.load(Ordering::Relaxed)
    }

    pub(super) fn record(&self, delivered: bool) {
        if !delivered {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn spawn(
        &self,
        chat: &ChatKey,
        tasks: &mut JoinSet<()>,
        stop: &CancellationToken,
        work: impl Future<Output = bool> + Send + 'static,
    ) {
        let Ok(pending) = self.pending.clone().try_acquire_owned() else {
            self.record(false);
            tracing::warn!(channel=?chat.channel,"local reply queue full, dropping reply");
            return;
        };
        let ordered = self.reserve(chat);
        let active = self.active.clone();
        let failures = self.failures.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            let _pending = pending;
            stop.run_until_cancelled(async {
                let _done = ordered.await;
                let _permit = active.acquire().await;
                if !work.await {
                    failures.fetch_add(1, Ordering::Relaxed);
                }
            })
            .await;
        });
    }
}

/// Full text of the latest shortened reply per chat. Memory only: the
/// transcript is the durable copy.
#[derive(Default)]
pub(super) struct FullReplies(Mutex<VecDeque<(ChatKey, String)>>);

impl FullReplies {
    const CHATS: usize = 32;
    const MAX_TEXT: usize = 64 * 1024;

    pub(super) fn save(&self, chat: &ChatKey, mut text: String) {
        outbox::clip(&mut text, Self::MAX_TEXT);
        let mut saved = self.0.lock().unwrap_or_else(|e| e.into_inner());
        saved.retain(|(key, _)| key != chat);
        if saved.len() == Self::CHATS {
            saved.pop_front();
        }
        saved.push_back((chat.clone(), text));
    }

    pub(super) fn get(&self, chat: &ChatKey) -> Option<String> {
        let saved = self.0.lock().unwrap_or_else(|e| e.into_inner());
        saved
            .iter()
            .find(|(key, _)| key == chat)
            .map(|(_, text)| text.clone())
    }
}

impl RouterShared {
    pub(super) fn replies(&self, kind: ChannelKind) -> &Replies {
        match kind {
            ChannelKind::Qqbot => &self.qq_replies,
            ChannelKind::Weixin => &self.wx_replies,
        }
    }

    pub(super) fn local_reply(
        &self,
        tasks: &mut JoinSet<()>,
        message: &InboundMessage,
        stop: &CancellationToken,
        text: impl Into<String>,
    ) {
        let chat = message.chat.clone();
        let channel = self.channels[&chat.channel].clone();
        let base = reply_base_for(message);
        let text = text.into();
        let shutdown = stop.clone();
        self.replies(message.chat.channel)
            .spawn(&message.chat, tasks, stop, async move {
                deliver_text(&channel, &chat, &base, &text, &shutdown).await
            });
    }
}
