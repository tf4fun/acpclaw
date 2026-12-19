# acpclaw

`acpclaw` connects Weixin (iLink) and QQ Bot v2 chats to local
[Agent Client Protocol](https://agentclientprotocol.com/) agents. One daemon
keeps a stdio process running for each configured agent. By default each chat
gets its own session. In v0.2 you can also share one personal agent session
across channels and schedule proactive messages.

```text
Weixin long poll ─┐
                  ├─► allowlist → dedup → route → session FIFO → ACP worker
QQ WebSocket ─────┘                                      │           │
                                                         │      stdio agent
IM REST replies ◄──────── text chunks + media ◄───────────┘
```

## Quick start

Use Rust 1.88+ on Linux and an installed, authenticated ACP agent. The example
uses `opencode acp`; replace the command if you use another agent.

```sh
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
acpclaw init-agent personal --dir ~/agents/personal
cp acpclaw.example.toml acpclaw.toml
acpclaw check
```

`init-agent <name>` defaults to `./agents/<name>`. It creates missing
`AGENTS.md` and `MEMORY.md` files and prints a pasteable `[[agents]]` entry.
It works without a config and preserves existing notes.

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

Send `/help`, then `/status` and a short prompt. Use Ctrl-C or SIGTERM to stop. All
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
  For [private approval](docs/approvals.md), set `permission_mode = "ask"`
  and explicitly whitelist the owner. Only actual ACP permission requests
  are gated. The tool category alone does not confirm the intended action:
  reject requests you cannot identify.
- `allow_from` checks sender IDs, including QQ member openids in groups.
  Omitted allows everyone; `[]` denies everyone. Agent `routes` entries use
  `channel` plus either `chat_id` or `peer_id`. Chat routes win over peer
  routes, then channel `default_agent`, then global `default_agent`.
  Unmatched messages are dropped.
- `session_scope = "per_chat"` (default) groups turns by channel, chat type
  and chat ID. Members of a group share its conversation for that agent.
  Use `"shared"` only for trusted chats: everyone routed to that agent shares
  history, the queue, model selection and session controls. Replies still go
  to the chat that sent each message.
- Weixin uses the saved login and returned base URL, or `account_id` with
  `token_env`/`token`. QQ uses `app_id_env`/`app_id` and
  `client_secret_env`/`client_secret`. Choose one source per credential.
- Keep one writer per `state_dir` (0700). Session IDs, login credentials,
  cursors and peer tokens are stored in private JSON files (0600). Queued
  messages are in memory. Crashed workers restart and try to reload sessions;
  interrupted prompts are not replayed.

## Agent memory

`init-agent` and `run` create missing files under each agent's `home_dir`
without replacing existing notes, including `MEMORY.md`:

- `memory/index.md` holds core facts and links to topic files.
- `memory/system/definition.md` tells the agent what to keep and how to prune it.

The first prompt of each new ACP session includes both files in
`<memory_context>`, up to 16,000 characters per file. This includes `/new`
and fallback after a failed load. Resuming a session skips injection.
Edit the files and use `/new` to pick up changes immediately.

Completed prompts and replies, including scheduled turns, are appended to
`conversations/YYYY-MM-DD.md` (UTC). Search with `grep -n 'topic' conversations/*.md`.
These plain-text logs and memory files are shared across the agent's chats,
even with `session_scope = "per_chat"`.

## Reply formatting

Set `markdown_mode` independently in `[channels.weixin]` and `[channels.qqbot]`.
`"strip"` (default) renders Markdown as plain text, preserving fenced code.
`"raw"` sends the original Markdown as text. QQ also supports `"native"`
(`msg_type: 2`), with one plain-text retry if QQ rejects it. Formatting
runs after `MEDIA:` extraction and before splitting replies into chunks.

## Images and files (v0.3)

Send an attachment with or without text. When the routed turn starts,
acpclaw saves each download under `<agent.home_dir>/.inbox/` with a unique,
sanitized filename. The agent receives your text and a line such as
`[Attachment saved: /srv/agent/.inbox/…-chart.png (image/png)]`.
Files stay there until removed. The limit is 25 MiB per file in either direction.

To return files, ask the agent to put one `MEDIA:` directive per line in
its final reply. For example:

```text
Here are the chart and the source data.
MEDIA:/srv/agent/chart.png
MEDIA:exports/data.csv
```

Relative paths start at the agent's `home_dir`. The chat receives the
remaining text first, followed by native attachments in order. A reply
can consist solely of directives. Absolute paths must stay inside `home_dir`. Parent traversal,
symlinks and multiply-linked files are rejected at upload time. Copy external
reports into the workspace first. This guards attachment delivery only; it
is not a sandbox for the underlying agent.

Weixin uses `https://novac2c.cdn.weixin.qq.com/c2c` by default. To override
it, set `cdn_base_url` under `[channels.weixin]`.

## Chat commands

Send a command as a standalone text message without attachments. `/help`
and `/whoami` run locally after the usual `allow_from`, deduplication and
routing checks. Both work while the agent is busy and never reach the model.

| Message | Effect |
| --- | --- |
| `/help` | List chat commands and their effects. |
| `/whoami` | In a DM, return only your sender ID for this channel, even in `shared` mode. Groups receive a prompt to use a DM, with no IDs. |
| `/new` | Wait for earlier turns, then create and save a fresh session. |
| `/stop` | Cancel the active prompt immediately, keeping queued turns. |
| `/status` | Show agent, phase, PID, uptime, session, activity and queue depth. |
| `/model` | Show the current model and IDs advertised by the ACP model selector. |
| `/model <id>` | Queue a switch to an advertised ID. The choice overrides `model` for this key across `/new` and restarts. |
| `/queue` | [Check progress](docs/queue.md) and your own pending turns in this DM. |
| `/clear` | Remove your waiting turns in this DM. Does not stop the active turn or remove scheduled jobs. |
| `/approve CODE`, `/deny CODE` | Answer a one-time `ask` permission request from the original DM within 60 seconds. |
| `/jobs` | List schedules and their last run time and outcome since startup. |
| `/remind 10m 水开了` | [Personal reminders](docs/reminders.md): send a one-off text after a delay. |
| `/remind daily 08:00 早餐` | Repeat daily at Beijing time (UTC+8), not the UTC cron clock. |
| `/reminders`, `/cancel <id>` | List or cancel your reminders. Proactive IM delivery is not guaranteed. |
| `/last` | [Recover a failed reply](docs/outbox.md) as text, without running the task again. |
| `/recall <keyword>` | [Search local notes and transcripts](docs/recall.md) in a single-owner workspace. |

These personal commands are for DMs only and do not use the model. They are
separate from configured `[[schedules]]` and do not grant shell access.

Use `/whoami` to verify an already admitted sender. It cannot bypass an
allowlist for initial setup. Weixin returns `from_user_id`; QQ DMs return
`user_openid`, which is distinct from the `member_openid` used for QQ groups.

Other text goes to the agent. Each session can queue 32 turns behind its active
turn. Replies split at 2,000 characters on Weixin and 4,000 on QQ. Typing
indicators are best-effort on Weixin and QQ DMs.

## Scheduled messages

```toml
[[schedules]]
name = "morning"
agent = "personal"
cron = "0 8 * * mon-fri"
prompt = "Summarize today's priorities from MEMORY.md."
deliver = { channel = "weixin", chat_type = "dm", chat_id = "peer@im.wechat" }
gate_command = ["test", "-s", "MEMORY.md"]
```

Give each job a unique name and choose either a positive `every_secs` (first
run after one interval) or a **UTC** cron expression: minute, hour, day of
month, month, weekday. Use `*`, lists, ranges, steps, or three-letter month
and weekday names. Sunday is 0 or 7. If both day fields are restricted,
either can match.

The optional gate runs as argv in the agent workspace. Exit 0 queues the
prompt; other exit codes silently mark it `gated`. The agent and delivery
target are explicit: use an enabled channel and a real peer or group ID.
Jobs share the interactive session queue, skip overlapping runs and stop
with the daemon. Delivery depends on the platform allowing proactive sends.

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
