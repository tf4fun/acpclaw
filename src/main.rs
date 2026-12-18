use std::path::PathBuf;
use std::sync::Arc;

use acpclaw::channels::{Channel, qqbot, weixin};
use acpclaw::config::Config;
use acpclaw::router;
use acpclaw::state;
use acpclaw::types::ChannelKind;
use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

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
    /// Create an agent workspace and print its configuration.
    InitAgent {
        name: String,
        #[arg(long)]
        dir: Option<PathBuf>,
    },
    /// Start resident workers and enabled channels.
    Run,
    /// Validate configuration, working directories and executables.
    Check,
    /// Obtain and save Weixin credentials by QR login.
    WeixinLogin,
}

fn init_agent(name: String, dir: Option<PathBuf>) -> Result<()> {
    use std::io::{ErrorKind, Write};
    if name.trim().is_empty() || std::path::Path::new(&name).file_name() != Some(name.as_ref()) {
        bail!("agent name must be a non-blank directory name");
    }
    let dir = dir.unwrap_or_else(|| PathBuf::from("agents").join(&name));
    acpclaw::memory::ensure_memory_scaffold(&dir)?;
    for (file, text) in [
        (
            "AGENTS.md",
            "# Agent instructions\n\nRead MEMORY.md at the start of each session. Ask before taking irreversible actions.\n",
        ),
        (
            "MEMORY.md",
            "# Memory\n\nRecord durable preferences and decisions here.\n",
        ),
    ] {
        match std::fs::File::create_new(dir.join(file)) {
            Ok(mut f) => f.write_all(text.as_bytes())?,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    println!(
        "[[agents]]\nname = {}\nhome_dir = {}\ncommand = [\"opencode\", \"acp\"]",
        serde_json::to_string(&name)?,
        serde_json::to_string(&dir.canonicalize()?)?
    );
    Ok(())
}

fn init_tracing(log_level: &str) {
    let filter = EnvFilter::try_new(log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

async fn run_daemon(config: Config) -> Result<()> {
    config.validate()?;
    if !config.channels.weixin.enabled && !config.channels.qqbot.enabled {
        bail!(
            "at least one channel must be enabled to run (channels.weixin.enabled or channels.qqbot.enabled)"
        );
    }
    init_tracing(&config.log_level);

    let store = state::open(&config.state_dir).await?;

    let mut channels: Vec<Arc<dyn Channel>> = Vec::new();
    if config.channels.weixin.enabled {
        channels.push(weixin::build(
            config.channels.weixin.clone(),
            Arc::clone(&store),
        )?);
    }
    if config.channels.qqbot.enabled {
        channels.push(qqbot::build(config.channels.qqbot.clone())?);
    }

    let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(128);
    let shutdown = CancellationToken::new();

    #[cfg(unix)]
    let signal = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
        }
    };
    #[cfg(not(unix))]
    let signal = tokio::signal::ctrl_c();
    let pool = acpclaw::acp::start_with_channels(&config.agents, &config.channels, store).await?;
    let router = match router::build(Arc::new(config), Arc::clone(&pool), channels.clone()) {
        Ok(router) => router,
        Err(error) => {
            pool.shutdown().await?;
            return Err(error);
        }
    };
    let mut router_handle = tokio::spawn(router.run(inbound_rx, shutdown.clone()));

    let mut channel_tasks: JoinSet<(ChannelKind, Result<()>)> = JoinSet::new();
    for channel in &channels {
        let kind = channel.kind();
        let sender = inbound_tx.clone();
        let token = shutdown.clone();
        let channel = Arc::clone(channel);
        channel_tasks.spawn(async move {
            let result = channel.run(sender, token).await;
            (kind, result)
        });
    }
    drop(inbound_tx);

    tracing::info!("acpclaw daemon running; send SIGINT or SIGTERM to stop");

    let mut failure: Option<anyhow::Error> = None;
    let mut router_finished = false;
    tokio::select! {
        biased;
        _ = signal => {
            tracing::info!("shutdown signal received");
        }
        joined = &mut router_handle => {
            router_finished = true;
            match joined {
                Ok(Ok(())) => {
                    failure = Some(anyhow::anyhow!("router exited unexpectedly"));
                }
                Ok(Err(error)) => {
                    tracing::error!(error = %error, "router failed");
                    failure = Some(error);
                }
                Err(error) => {
                    tracing::error!(error = %error, "router task failed");
                    failure = Some(anyhow::anyhow!("router task failed: {error}"));
                }
            }
        }
        joined = channel_tasks.join_next(), if !channel_tasks.is_empty() => {
            match joined {
                Some(Ok((kind, Ok(())))) => {
                    tracing::warn!(channel = ?kind, "channel exited; shutting down");
                    failure = Some(anyhow::anyhow!(
                        "channel {kind:?} exited unexpectedly"
                    ));
                }
                Some(Ok((kind, Err(error)))) => {
                    tracing::error!(channel = ?kind, error = %error, "channel failed");
                    failure = Some(error);
                }
                Some(Err(error)) => {
                    tracing::error!(error = %error, "channel task failed");
                    failure = Some(anyhow::anyhow!("channel task failed: {error}"));
                }
                None => {}
            }
        }
    }

    // Stop ingress and in-flight turns first, then join everything.
    shutdown.cancel();

    if !router_finished {
        match tokio::time::timeout(std::time::Duration::from_secs(10), &mut router_handle).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => {
                if failure.is_none() {
                    failure = Some(error);
                }
            }
            Ok(Err(error)) => {
                if failure.is_none() {
                    failure = Some(anyhow::anyhow!("router task failed: {error}"));
                }
            }
            Err(_) => {
                tracing::warn!("router did not stop within 10s; aborting");
                router_handle.abort();
                let _ = router_handle.await;
            }
        }
    }

    while let Some(joined) = channel_tasks.join_next().await {
        match joined {
            Ok((_kind, Ok(()))) => {}
            Ok((_kind, Err(error))) => {
                if failure.is_none() {
                    failure = Some(error);
                }
            }
            Err(error) if !error.is_cancelled() => {
                if failure.is_none() {
                    failure = Some(anyhow::anyhow!("channel task failed: {error}"));
                }
            }
            Err(_) => {}
        }
    }

    if let Err(error) = pool.shutdown().await {
        tracing::error!(error = %error, "worker pool shutdown failed");
        if failure.is_none() {
            failure = Some(error);
        }
    }

    match failure {
        Some(error) => Err(error),
        None => {
            tracing::info!("acpclaw daemon stopped");
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::InitAgent { name, dir } => init_agent(name, dir),
        Command::Check => {
            let config = Config::load(&cli.config)?;
            config.validate()?;
            println!("configuration OK ({} agent(s))", config.agents.len());
            Ok(())
        }
        Command::Run => run_daemon(Config::load(&cli.config)?).await,
        Command::WeixinLogin => {
            let config = Config::load(&cli.config)?;
            // Login bootstrap is deliberately independent of agent and
            // other-channel validation: it needs only a valid Weixin base
            // URL and a writable state directory, and it works while the
            // Weixin channel is still disabled.
            init_tracing(&config.log_level);
            config.channels.weixin.validate_base_url()?;
            let store = state::open(&config.state_dir).await?;
            weixin::login(&config.channels.weixin, store).await
        }
    }
}
