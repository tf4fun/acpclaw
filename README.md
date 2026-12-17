# acpclaw

`acpclaw` connects Weixin (iLink) and QQ Bot v2 text chats to local
[Agent Client Protocol](https://agentclientprotocol.com/) agents. One daemon
keeps a stdio process running for each configured agent. Each chat gets its
own session; group members share the group's conversation for that agent.

```text
Weixin long poll ─┐
                  ├─► allowlist → dedup → route → per-chat FIFO → ACP worker
QQ WebSocket ─────┘                                      │           │
                                                         │      stdio agent
IM REST replies ◄──────── ordered text chunks ◄───────────┘
```

## Quick start

Use Rust 1.88+ on Linux and an installed, authenticated ACP agent. The example
uses `opencode acp`; replace the command if you use another agent.

```sh
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
mkdir -p ~/agents/personal
cp acpclaw.example.toml acpclaw.toml
acpclaw check
```

`check` validates local settings, workspaces, executables and enabled-channel
credentials without starting agents, contacting services or writing state.
Both channels start disabled in the [example](acpclaw.example.toml).

1. **Weixin:** With the daemon stopped, run `acpclaw weixin-login`. Encode
   the printed URL as a QR code (e.g. `qrencode -t ANSIUTF8 'URL'`), scan it
   in WeChat and confirm on your phone. Login works with Weixin disabled.
2. **QQ:** Set `QQ_APP_ID` and `QQ_CLIENT_SECRET` in the daemon's environment
   if using the example's QQ settings. No QR login is needed for QQ.
3. Set `enabled = true` for at least one channel and replace the example
   `allow_from` entries with your real sender IDs. Run:

```sh
acpclaw check
acpclaw run
```

Send `/status`, then a short prompt. Use Ctrl-C or SIGTERM to stop. All
commands accept `--config /path/to/acpclaw.toml` (default: `./acpclaw.toml`).

## Configuration

Minimal `acpclaw.toml` after Weixin login:

```toml
default_agent = "personal"
state_dir = "~/.local/state/acpclaw"
log_level = "info"

[[agents]]
name = "personal"
home_dir = "~/agents/personal"
command = ["opencode", "acp"]
permission_mode = "deny_all"

[channels.weixin]
enabled = true
allow_from = ["peer@im.wechat"]
```

- Each `[[agents]]` needs a unique name, distinct existing workspace and
  command argv (no shell). Optional `env` overrides child variables; `model`
  must be advertised by the agent. Relative workspace and state paths resolve
  beside the config. The workspace is **not a sandbox**. `auto_approve`
  (default) grants ACP permission requests; `deny_all` rejects them.
- `allow_from` checks sender IDs, including QQ member openids in groups.
  Omitted allows everyone; `[]` denies everyone. Agent `routes` entries use
  `channel` plus either `chat_id` or `peer_id`. Chat routes win over peer
  routes, then channel `default_agent`, then global `default_agent`.
  Unmatched messages are dropped.
- Weixin uses the saved login and returned base URL, or `account_id` with
  `token_env`/`token`. QQ uses `app_id_env`/`app_id` and
  `client_secret_env`/`client_secret`. Choose one source per credential.
- Keep one writer per `state_dir` (0700). Session IDs, login credentials,
  cursors and peer tokens are stored in private JSON files (0600). Queued
  messages are in memory. Crashed workers restart and try to reload sessions;
  interrupted prompts are not replayed.

## Chat commands

| Message | Effect |
| --- | --- |
| `/new` | Wait for earlier turns, then create and save a fresh session. |
| `/stop` | Cancel the active prompt immediately, keeping queued turns. |
| `/status` | Show agent, phase, PID, uptime, session, activity and queue depth. |

Other text goes to the agent. Each chat can queue 32 turns behind its active
turn. Replies split at 2,000 characters on Weixin and 4,000 on QQ.

## Raspberry Pi with runit

On a 64-bit Pi, build as above and install `target/release/acpclaw` in
`/usr/local/bin`. Set up the agent, workspace, config and login as the service
user (here `pi`). For a runit installation supervising `/etc/service`, create
`/etc/sv/acpclaw/run`:

```sh
#!/bin/sh
exec 2>&1
export HOME=/home/pi
export PATH="$HOME/.local/bin:$HOME/.opencode/bin:/usr/local/bin:/usr/bin:/bin"
cd "$HOME" || exit 1
exec chpst -u pi:pi /usr/local/bin/acpclaw run --config "$HOME/acpclaw.toml"
```

For QQ, supply the two variables via `chpst -e /etc/acpclaw/env` before
`-u pi:pi`, one private file per variable. Enable and smoke-test:

```sh
sudo chmod +x /etc/sv/acpclaw/run
sudo ln -s /etc/sv/acpclaw /etc/service/acpclaw
sudo sv status /etc/service/acpclaw
```

Check `/status` in chat. Use `sudo sv down /etc/service/acpclaw` before
repeating login and `sudo sv up /etc/service/acpclaw` afterward.

## Offline tests

After `cargo fetch --locked`, run `RUST_TEST_THREADS=2 cargo test --locked --offline`.
Tests use loopback HTTP/WebSocket servers and a Rust mock agent. No live
accounts or installed agent are required.
