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
    /// Forward MCP stdio requests from a configured ACP agent.
    Mcp,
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

fn validate_config(config: &mut Config, running: bool) -> Result<bool> {
    let login = if running {
        config.prepare_for_run()?
    } else {
        Some(config.prepare()?)
    };
    let scanner = login == Some(true);
    let start_weixin = config.channels.weixin.enabled && login.is_some();
    for agent in &config.agents {
        use acpclaw::config::PermissionMode;
        let mode = match agent.permission_mode {
            PermissionMode::AutoApprove => continue,
            PermissionMode::Ask => "ask",
            PermissionMode::DenyAll => "deny_all",
        };
        if agent.save_memory_on_new {
            eprintln!(
                "warning: agent {} uses save_memory_on_new with permission_mode = {mode}. The unattended /new save cannot obtain approval and writes requiring permission will be denied.",
                agent.name
            );
        }
    }
    // Keep access policy visible for both commands, even with logging disabled.
    let weixin = &config.channels.weixin;
    let qqbot = &config.channels.qqbot;
    for (name, enabled, allow_from) in [
        ("weixin", start_weixin, &weixin.allow_from),
        ("qqbot", qqbot.enabled, &qqbot.allow_from),
    ] {
        if !enabled {
            continue;
        }
        match allow_from.as_deref() {
            Some([]) => eprintln!("{name} access policy: deny everyone"),
            Some([id]) if name == "weixin" && scanner => {
                eprintln!(
                    "weixin access policy: scanner only ({})",
                    weixin::masked_id(id)
                );
            }
            Some(ids) if !ids.iter().any(|id| id == "*") => {
                eprintln!("{name} access policy: {} trusted sender(s)", ids.len());
            }
            _ => {
                let setting = if allow_from.is_none() {
                    "is unset"
                } else {
                    "uses wildcard *"
                };
                let hint = if name == "weixin" && allow_from.is_none() {
                    " Scanner unknown. For QR login, run weixin-login again without an explicit token."
                } else {
                    ""
                };
                eprintln!(
                    "warning: channels.{name}.allow_from {setting}, allowing everyone to send messages. \
                     Agents using permission_mode = \"auto_approve\" (the default) grant ACP permission \
                     requests without confirmation. Set allow_from to trusted sender IDs.{hint}"
                );
            }
        }
    }
    Ok(start_weixin)
}

async fn run_daemon(mut config: Config) -> Result<()> {
    let start_weixin = validate_config(&mut config, true)?;
    if !config.channels.weixin.enabled && !config.channels.qqbot.enabled {
        bail!(
            "at least one channel must be enabled to run (channels.weixin.enabled or channels.qqbot.enabled)"
        );
    }
    init_tracing(&config.log_level);

    let _lock = state::lock_daemon(&config.state_dir)?;
    let store = state::open_for_daemon(&config.state_dir, start_weixin).await?;

    let mut channels: Vec<Arc<dyn Channel>> = Vec::new();
    if start_weixin {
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
    let pool = acpclaw::acp::start_daemon(&config, store, std::env::current_exe()?).await?;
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
                failure.get_or_insert(error);
            }
            Ok(Err(error)) => {
                failure.get_or_insert_with(|| anyhow::anyhow!("router task failed: {error}"));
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
                failure.get_or_insert(error);
            }
            Err(error) if !error.is_cancelled() => {
                failure.get_or_insert_with(|| anyhow::anyhow!("channel task failed: {error}"));
            }
            Err(_) => {}
        }
    }

    if let Err(error) = pool.shutdown().await {
        tracing::error!(error = %error, "worker pool shutdown failed");
        failure.get_or_insert(error);
    }

    match failure {
        Some(error) => Err(error),
        None => {
            tracing::info!("acpclaw daemon stopped");
            Ok(())
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    // A relay uses just one blocking thread, independent of Tokio and config.
    if matches!(cli.command, Command::Mcp) {
        return acpclaw::mcp::forward();
    }
    run_cli(cli)
}

#[tokio::main]
async fn run_cli(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Mcp => unreachable!(),
        Command::InitAgent { name, dir } => init_agent(name, dir),
        Command::Check => {
            let mut config = Config::load(&cli.config)?;
            validate_config(&mut config, false)?;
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
            let store = state::open_for_login(&config.state_dir).await?;
            weixin::login(&config.channels.weixin, store).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_saved_login_isolated_to_weixin_without_relaxing_other_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("weixin-credentials.json");
        for bad in [b"".as_slice(), b"{damaged", b"\xffbad"] {
            std::fs::write(&path, bad).unwrap();
            let mut config: Config = toml::from_str(
                r#"
            [[agents]]
            name="example"
            home_dir="."
            command=["true"]
            [channels.weixin]
            enabled=true
            [channels.qqbot]
            enabled=true
            app_id="example"
            client_secret="example"
            allow_from=["owner"]
            "#,
            )
            .unwrap();
            config.state_dir = dir.path().into();
            assert!(
                config.validate().is_err(),
                "check must still reject the invalid login"
            );
            assert!(
                !validate_config(&mut config, true).unwrap(),
                "healthy channel must be allowed to run alone"
            );
            assert!(config.channels.weixin.enabled && config.channels.weixin.token.is_none());
            assert_eq!(
                config.channels.qqbot.allow_from.as_ref().unwrap(),
                &["owner"]
            );
            config.channels.qqbot.enabled = false;
            assert!(validate_config(&mut config, true).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), bad);
        }
    }
}
