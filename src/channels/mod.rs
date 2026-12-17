use std::num::NonZeroUsize;

use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::types::{ChannelKind, ChatKey, InboundMessage, OutboundMessage, ReplyContext};

pub mod qqbot;
pub mod weixin;

/// One receiver loop per enabled channel; sends may overlap receiving.
pub trait Channel: Send + Sync {
    fn kind(&self) -> ChannelKind;
    fn max_chars(&self) -> NonZeroUsize;
    fn run(
        &self,
        inbound: mpsc::Sender<InboundMessage>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<()>>;
    fn send(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>>;
    fn send_media(
        &self,
        _chat: ChatKey,
        _context: ReplyContext,
        _path: std::path::PathBuf,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { anyhow::bail!("channel does not support media") })
    }
    fn send_typing<'a>(
        &'a self,
        _chat: &'a ChatKey,
        _reply_context: Option<&'a ReplyContext>,
        _active: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}
