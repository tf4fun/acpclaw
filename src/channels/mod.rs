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
    fn strip_markdown(&self) -> bool {
        false
    }
    fn format_text<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        if self.strip_markdown() {
            crate::format::markdown_to_plain(text).into()
        } else {
            text.into()
        }
    }
    fn send(&self, mut message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        if let std::borrow::Cow::Owned(text) = self.format_text(&message.text) {
            message.text = text;
        }
        self.send_chunk(message)
    }
    /// The router formats the full reply before splitting it into these chunks.
    fn send_chunk(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>>;
    fn send_media(
        &self,
        _chat: ChatKey,
        _context: ReplyContext,
        _path: crate::media::MediaPath,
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
