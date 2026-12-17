use std::num::NonZeroUsize;
use std::sync::Arc;

use anyhow::{Result, bail};
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::acp::WorkerPool;
use crate::channels::Channel;
use crate::config::Config;
use crate::types::{InboundMessage, SlashCommand, TurnKey};

pub fn route(_config: &Config, _message: &InboundMessage) -> Result<Option<TurnKey>> {
    bail!("routing is pending M1")
}

pub fn parse_command(_text: &str) -> Option<SlashCommand> {
    todo!("command parsing is pending M1")
}

pub fn chunks(_text: &str, _max_chars: NonZeroUsize) -> Vec<&str> {
    todo!("reply chunking is pending M1")
}

/// Owns deduplication, turn queues, command dispatch and reply delivery.
pub trait Router: Send {
    fn run(
        self: Box<Self>,
        inbound: mpsc::Receiver<InboundMessage>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>>;
}

pub fn build(
    _config: Arc<Config>,
    _workers: Arc<dyn WorkerPool>,
    _channels: Vec<Arc<dyn Channel>>,
) -> Result<Box<dyn Router>> {
    bail!("router is pending M1")
}
