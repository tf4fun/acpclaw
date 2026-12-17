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
        Command::Check => config.validate(),
        Command::Run => {
            config.validate()?;
            bail!("daemon wiring is pending M3")
        }
        Command::WeixinLogin => {
            let store = state::open(&config.state_dir).await?;
            weixin::login(&config.channels.weixin, store).await
        }
    }
}
