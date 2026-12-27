use std::num::NonZeroUsize;

use anyhow::Result;
use futures::future::BoxFuture;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::types::{ChannelKind, ChatKey, InboundMessage, OutboundMessage, ReplyContext};

pub mod qqbot;
mod quotes;
pub mod weixin;

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// One receiver loop per enabled channel; sends may overlap receiving.
pub trait Channel: Send + Sync {
    fn kind(&self) -> ChannelKind;
    fn max_chars(&self) -> NonZeroUsize;
    fn status(&self) -> &'static str {
        "running"
    }
    fn typing_uses_reply(&self, _chat: &ChatKey) -> bool {
        false
    }
    /// The observer must never block. Its sender future lives only as long as the prompt.
    fn tool_progress(
        &self,
        _chat: &ChatKey,
        _base: &mut ReplyContext,
    ) -> Option<(crate::acp::ToolObserver, BoxFuture<'_, ()>)> {
        None
    }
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
