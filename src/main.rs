use std::path::PathBuf;

use acpclaw::{channels::weixin, config::Config, state};
use anyhow::{Result, bail};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about = "Personal ACP messaging gateway")]
struct Cli {
    #[command(subcommand)]
    command: Command,
    #[arg(long, global = true, default_value = "acpclaw.toml")]
    config: PathBuf,
}

#[derive(Subcommand)]
enum Command {
    /// Start resident workers and enabled channels.
    Run,
    /// Validate configuration, working directories and executables.
    Check,
    /// Obtain and save Weixin credentials by QR login.
    WeixinLogin,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)?;
    match cli.command {
        Command::Check => {
            config.validate()?;
            println!("configuration OK ({} agent(s))", config.agents.len());
            Ok(())
        }
        Command::Run => {
            config.validate()?;
            if !config.channels.weixin.enabled && !config.channels.qqbot.enabled {
                bail!(
                    "at least one channel must be enabled to run (channels.weixin.enabled or channels.qqbot.enabled)"
                );
            }
            bail!("daemon wiring is pending M3")
        }
        Command::WeixinLogin => {
            // Login bootstrap is deliberately independent of agent and
            // other-channel validation: it needs only a valid Weixin base
            // URL and a writable state directory, and it works while the
            // Weixin channel is still disabled.
            config.channels.weixin.validate_base_url()?;
            let store = state::open(&config.state_dir).await?;
            weixin::login(&config.channels.weixin, store).await
        }
    }
}
