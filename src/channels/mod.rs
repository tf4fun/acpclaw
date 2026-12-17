use std::num::NonZeroUsize;

use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::types::{ChannelKind, InboundMessage, OutboundMessage};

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
}
