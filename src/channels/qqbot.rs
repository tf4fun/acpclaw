use std::sync::Arc;

use anyhow::{Result, bail};

use super::Channel;
use crate::config::QqbotConfig;

pub fn build(_config: QqbotConfig) -> Result<Arc<dyn Channel>> {
    bail!("QQ Bot channel is pending M3")
}
