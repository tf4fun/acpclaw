use std::sync::Arc;

use anyhow::{Result, bail};

use super::Channel;
use crate::config::WeixinConfig;
use crate::state::StateStore;

pub async fn login(_config: &WeixinConfig, _state: Arc<dyn StateStore>) -> Result<()> {
    bail!("Weixin QR login is pending M3")
}

pub fn build(_config: WeixinConfig, _state: Arc<dyn StateStore>) -> Result<Arc<dyn Channel>> {
    bail!("Weixin channel is pending M3")
}
