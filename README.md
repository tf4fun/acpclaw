# acpclaw

`acpclaw` connects Weixin (iLink) and QQ Bot v2 chats to local
[Agent Client Protocol](https://agentclientprotocol.com/) agents. One daemon
keeps a stdio process running for each configured agent. By default each chat
gets its own session. You can also share one personal agent session across
channels, schedule proactive messages and enable private MCP tools.

**Upgrading from 0.4?** Read the [0.5 changes and downgrade notes](CHANGELOG.md).
Omitting `allow_from` with a saved Weixin QR login now admits only the scanner
when their ID is available. Back up state before starting the new version.

```text
Weixin long poll ─┐
                  ├─► allowlist → dedup → route → session FIFO → ACP worker
QQ WebSocket ─────┘                                      │           │
                                                         │      stdio agent
IM REST replies ◄──────── text chunks + media ◄───────────┘
```

## Quick start

Use Rust 1.88+ on Linux and an installed, authenticated ACP agent. The example
uses `opencode acp`. See [tested ACP agents](docs/agents.md) for version details.

```sh
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
acpclaw init-agent personal --dir ~/agents/personal
cp acpclaw.example.toml acpclaw.toml
acpclaw check
```

`init-agent <name>` defaults to `./agents/<name>`. It creates missing
`AGENTS.md` and `MEMORY.md` files and prints a pasteable `[[agents]]` entry.
It also sets up `memory/` and `conversations/`. It works without a config and preserves existing notes.

`check` validates local settings, workspaces, executables and enabled-channel
credentials without starting agents, contacting services or writing state.
Both channels start disabled in the [example](acpclaw.example.toml).

1. **Weixin:** With the daemon stopped, run `acpclaw weixin-login`. Encode
   the printed URL as a QR code (e.g. `qrencode -t ANSIUTF8 'URL'`), scan it
   in WeChat and confirm on your phone. Login works with Weixin disabled.
2. **QQ:** Set `QQ_APP_ID` and `QQ_CLIENT_SECRET` in the daemon's environment
   if using the example's QQ settings. No QR login is needed for QQ.
3. Set `enabled = true` for at least one channel and replace the example
   `allow_from` entries with your real sender IDs. For scanner-only access
   after Weixin QR login, remove the example Weixin `allow_from` line.
   Check the displayed policy before starting the daemon.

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
# A saved scanner ID restricts access to the scanner by default.
```

- Each `[[agents]]` needs a unique name, distinct existing workspace and
  command argv (no shell). Optional `env` overrides child variables; `model`
  must be advertised by the agent. Relative workspace and state paths resolve
  beside the config. The workspace is **not a sandbox**. `auto_approve`
  (default) grants ACP permission requests; `deny_all` rejects them.
  For [private approval](docs/approvals.md), set `permission_mode = "ask"`
  and restrict access to the owner. Notices prioritize the command over
  the title and count omitted characters. They also show the category and
  any available path or URL. The agent supplies these details and
  masking is best effort. Reject requests you cannot identify. Only actual
  ACP permission requests are gated.
- `allow_from` checks sender IDs, including QQ member openids in groups.
  **Upgrade change in 0.5** — With a saved Weixin QR login, omitting this
  field admits only the scanner. Other people who previously relied on
  omission will be denied. To keep their access, list all trusted senders,
  including the scanner. A different QR login takes effect on the next start.
  With an explicit token, an older login missing the scanner ID, or QQ,
  omission still admits everyone. Set a list or log in again for Weixin.
  `allow_from = []` denies everyone. `allow_from = ["*"]` explicitly allows
  everyone on either channel and cannot be mixed with IDs. It confers no
  approval, recall or agent tool write privileges. Both `check` and `run`
  report the effective policy and warn about open channels. The default
  `auto_approve` can allow a sender to trigger actions without confirmation.
  Agent `routes` entries use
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
- Weixin `tool_progress = true` enables experimental [tool updates in DMs](docs/queue.md).
- `run` holds an exclusive lock on `state_dir` (0700). `check` does not lock it. Session IDs, login credentials,
  cursors and peer tokens are stored in private JSON files (0600). Queued
  messages are in memory. Crashed workers restart and try to reload sessions;
  interrupted prompts are not replayed.

## Agent memory

`init-agent` and `run` create missing files under each agent's `home_dir`
without replacing existing notes, including `MEMORY.md`. You can link
`memory/`, `conversations/` or their files to a trusted notes directory.
The gateway follows these links for template creation, memory reads and
history writes. Check who can edit the targets. `/recall` skips links and
names skipped directories. `init-agent` sends history warnings to standard error.

- `memory/index.md` holds core facts and links to topic files.
- `memory/system/definition.md` tells the agent what to keep and how to prune it.

The first prompt of each new ACP session includes both files in
`<memory_context>`, up to 16,000 characters per file. This includes `/new`
and fallback after a failed load. Resuming a session skips injection.
Edit the files and use `/new` to pick up changes immediately.

Set `save_memory_on_new = true` per agent to ask a nonempty old session to
save durable facts before `/new`. The save runs silently with no gateway
tools or interactive approvals. It times out after 120 seconds. Use `/stop`
during the save to skip it. A failed or denied save is reported with the
reset. `check` and `run` warn if `ask` or `deny_all` may prevent writes.
Sessions from older versions have no empty flag and are treated as potentially used.

Completed prompts and replies, including scheduled turns, are appended to
`conversations/YYYY-MM-DD.md` (UTC). The header records the original chat
and sender if known, including in shared sessions. Search old and new logs
with [`/recall`](docs/recall.md) or `grep -n 'topic' conversations/*.md`.
These plain-text logs and memory files are shared across the agent's chats,
even with `session_scope = "per_chat"`.

If the agent stops at `max_tokens` or `max_turn_requests` with some text,
the reply and transcript include that text and the reason it stopped.
Failed DM delivery can be recovered with `/last`. Partial text never sends
files or requests silence. Scheduled runs deliver it and still count as failed.

## Reply formatting

By default the chat receives only what the agent writes after its last tool
call, plus files from every step. If the last step has no text, the latest
step with text is used. Send `/full` for the most recent shortened reply
even without a hint. The hint appears only when a single omitted step has
more text than the answer, excluding file directives and outer whitespace. Set
`reply_mode = "all"` per agent to always send every step.

Set `markdown_mode` independently in `[channels.weixin]` and `[channels.qqbot]`.
`"strip"` (default) renders Markdown as plain text, preserving fenced code.
`"raw"` sends the original Markdown as text. QQ also supports `"native"`
(`msg_type: 2`), with one plain-text retry if QQ rejects it. Formatting
runs after `MEDIA:` extraction and before splitting replies into chunks.

## Voice, quotes, images and files

When Weixin supplies a voice transcript, the agent sees the text prefixed
with [语音转文字] and no audio is downloaded. Without a transcript, the
audio is handled as a file. Voice, quoted text and filenames cannot issue
commands. You can still quote an approval request and type /approve CODE.

Weixin and QQ can supply a quoted message or just an ID. The gateway
retains summaries of up to 50 incoming or outgoing messages per chat
(500 characters each, 32 recent chats per channel, in memory). An ID-only
quote shows as unavailable after restart, eviction or a missing platform
ID. A chat or message ID over 1,024 bytes is skipped by this cache.
Quotes are included in prompts and therefore in saved conversations.

Send an attachment with or without text. A file sent alone waits up to
five seconds for a caption. Set `attachment_wait_secs = 0` at the top of
the config to skip the wait. Idle text starts immediately. When busy,
the [queue](docs/queue.md) combines consecutive messages from one sender.
When the routed turn starts,
acpclaw saves each download under `<agent.home_dir>/.inbox/` with a unique,
sanitized filename. The agent receives your text and a line such as
`[Attachment saved: /srv/agent/.inbox/…-chart.png (image/png)]`.
The limit is 25 MiB per file in either direction. When the agent advertises
`promptCapabilities.image`, the prompt also includes up to four images of
at most 5 MiB each. Other files are represented by their paths.

By default downloads stay until removed. Set `inbox_retention_days` on an
agent to a positive number to remove older downloads at startup and daily.
Cleanup only checks regular files directly inside `.inbox` by modification
time and skips links and directories. Keep files needed later elsewhere.

To return files, ask the agent to put one `MEDIA:` directive per line in
its final reply. For example:

```text
Here are the chart and the source data.
MEDIA:/srv/agent/chart.png
MEDIA:exports/data.csv
```

Relative paths start at the agent's `home_dir`. The chat receives the
remaining text first, followed by native attachments in order. A reply
can consist solely of directives. Absolute paths must stay inside `home_dir`.
Parent traversal, symlinks and multiply-linked files are rejected at upload
time. Copy external reports into the workspace first. The gateway tries
each file once and lists skipped or unconfirmed files by name at the end.
These limits apply to attachment delivery. The agent runs with its own OS permissions.

Weixin uses `https://novac2c.cdn.weixin.qq.com/c2c` by default. To override
it, set `cdn_base_url` under `[channels.weixin]`.

## Optional agent tools

Set `tools = true` in an agent entry to offer `schedule` and `send_file`
via stdio MCP at session creation and load. The agent must support MCP.
The default is off. The gateway launches no public listener. It exposes
`state_dir/mcp.sock` (0600, full path up to 103 UTF-8 bytes) and passes a
random session token to the `acpclaw mcp` subprocess. Tokens expire on
session replacement or agent restart. They prevent accidental cross-session
use. A malicious agent running under the daemon's OS account can still
access that account's files and processes.

- Tools use the active chat and sender. Writes require a named sender in
  the effective allowlist. For `shared` sessions every enabled channel
  must have exactly one named owner. Scheduled turns have no tool access.
  These restrictions are independent of the ACP permission request policy.
- In DMs, `schedule` can create a message or agent prompt, list tasks or
  cancel by ID. The gateway sends confirmation after saving. `/reminders`
  and `/cancel` use the same IDs and 16-item limit. [Timing and examples](docs/reminders.md).
- `send_file` sends a workspace file immediately to the current chat. Its
  optional caption must be a single line of at most 512 characters without
  control characters. It uses the same checks as `MEDIA:`. Neither tool
  accepts a destination supplied by the model.
- Keep each MCP request within 64 KiB. An oversized line or a lost socket
  produces a JSON-RPC error. The relay continues with the next request.
  Check the result of a write before retrying after a connection loss.

**Downgrade warning.** The gateway reads v0.4 reminders. After it has saved
new fields in `reminders.json`, v0.4 cannot read that file. Back up state
before upgrading. Stop the daemon before restoring a backup and review
already-delivered reminders before restarting.

## Chat commands

Send a command as a standalone text message without attachments. `/help`
and `/whoami` run locally after the usual `allow_from`, deduplication and
routing checks. Both work while the agent is busy and never reach the model.

| Message | Effect |
| --- | --- |
| `/help`, `/commands` | List chat commands. |
| `/whoami`, `/id` | Show your sender ID in a DM. |
| `/new`, `/reset` | Wait for earlier turns, then start a fresh session. |
| `/resume`, `/sessions` | [List up to five previous DM sessions](docs/queue.md). Use `/resume 1` to return to the latest. Requires `per_chat` and ACP loading support. |
| `/stop` | Stop the active turn. When idle, cancel your batch of attachments waiting for a caption. |
| `/verbose`, `/v` | Show this chat's reply mode. Add `on` (`all`, `new`, `full`) or `off` to override it until restart. |
| `/full` | Show the latest shortened reply in this chat in full. Kept in memory until a newer one or a restart. |
| `/status` | Show worker and channel state, turn duration, queue depth and available ACP plan and token usage. |
| `/model`, `/models` | Show the current model and IDs advertised by the ACP model selector. |
| `/model <id>` | Queue a switch to an advertised ID. The override survives `/new` and restarts while the agent offers that ID. |
| `/model reset` | Clear the override. Use the configured model or the agent's initial model. |
| `/model default` | Select the ID `default` if listed. Otherwise clear the override. |
| `/queue`, `/q` | [Check progress](docs/queue.md) in a DM. Use `list`, `rm N`, `clear` or add prompt text. |
| `/clear` | Show guidance only. |
| `/approve CODE`, `/deny CODE` | Answer a one-time `ask` permission request from the original DM within 60 seconds. |
| `/jobs`, `/cron` | List configured schedules, their last run and delivery status. |
| `/remind 10m 水开了` | [Personal reminders](docs/reminders.md): send a one-off text after a delay. |
| `/remind daily 08:00 早餐` | Repeat at local wall time (Asia/Shanghai by default). |
| `/reminders`, `/cancel <id>` | List or cancel your reminders. Proactive IM delivery is not guaranteed. |
| `/last` | [Recover a failed reply](docs/outbox.md) as text, without running the task again. |
| `/recall <keyword>` | [Search local notes and transcripts](docs/recall.md) in a single-owner workspace. |

The personal commands `/whoami`, `/resume`, `/queue`, `/clear`, `/approve`, `/deny`,
`/remind`, `/reminders`, `/cancel`, `/last` and `/recall` require a DM.
Use `/jobs` for configured schedules. Use `/reminders` for tasks created
in the current DM.

Use `/whoami` to verify an already admitted sender. It cannot bypass an
allowlist for initial setup. Weixin returns `from_user_id`; QQ DMs return
`user_openid`, which is distinct from the `member_openid` used for QQ groups.

Other text goes to the agent. Each session can queue 32 messages behind its active
turn. Replies split at 2,000 characters on Weixin and 4,000 on QQ. Typing
indicators refresh every five seconds on Weixin. QQ DMs get one best-effort
60-second indicator to conserve the reply quota. QQ typing, approvals,
text and media share a reply sequence. Beyond four replies in a DM or
five in a group, remaining chunks need proactive delivery permission.
Local replies run in chat order with separate limits per channel.
An expired Weixin poll (`-14`) pauses polling for an hour. Check `/status`
via another channel, stop the daemon, then run `acpclaw weixin-login`.

When starting or loading a session, acpclaw clears a saved `/model` override
that the agent no longer offers. It falls back to the configured `model` or
the agent default and includes a notice in the next reply. Use `/model` to
see the available choices. An unsupported `model` in the config still raises
an error when applied.

`/stop` interrupts an attachment download, worker wait or session setup,
including `/new`, `/resume` and `/model`. Each worker has 30 seconds to answer
`initialize` before a retry with backoff. For a prompt already sent,
acpclaw sends `session/cancel` and waits up to 3 seconds for the prompt to end.
If it stays stuck, acpclaw restarts that agent to stop the process and prevent
late output from reaching the next turn. **This also interrupts other active
chats on the same agent.** Interrupted prompts are never replayed. Queued
turns wait for the worker to be ready again.

### Moving from Hermes or OpenClaw

- Send `/new` or `/reset` alone. Both start a fresh session. Arguments
  only show usage. `/clear` leaves the session and queue intact.
- `/queue clear` removes your pending DM turns. Queue modes, editing and
  reordering are unsupported.
- [Approvals](docs/approvals.md) require a code. `/approve CODE allow-once`
  and `/approve CODE deny` work. Session and permanent grants are refused.
- `/verbose` controls the text of replies. `/models` shares the `/model`
  selector. `/cron` is read-only.

## Scheduled messages

```toml
[[schedules]]
name = "morning"
agent = "personal"
cron = "0 8 * * mon-fri"
prompt = "Check memory/index.md for deadlines. If nothing is due, reply [SILENT]."
deliver = { channel = "weixin", chat_type = "dm", chat_id = "peer@im.wechat" }
timeout_secs = 3600
gate_command = ["test", "-s", "memory/index.md"]
```

Give each job a unique name and choose either a positive `every_secs` (first
run after one interval) or a five-field cron expression in the job time zone: minute, hour, day of
month, month, weekday. Use `*`, lists, ranges, steps, or three-letter month
and weekday names. Sunday is 0 or 7. If both day fields are restricted,
either can match.

Top-level `timezone` accepts an IANA name such as `"America/New_York"` and
sets the clock for cron, reminders and status displays. A schedule's
`timezone` overrides the cron clock. If neither is set, cron uses UTC and
reminders use Asia/Shanghai. In a daylight saving gap the job runs at the
first valid minute. During a fold only the first occurrence is used.
Set `catch_up_secs` on cron jobs to recover only the latest missed time after
a restart or suspend (0 by default, maximum 86400). New jobs and changed
expressions or clocks start fresh. A claim is written to `schedules.json`
before enqueueing. A crash can leave an interrupted job, never an automatic
second attempt at that occurrence. A corrupt journal is renamed to
`schedules.json.corrupt-<id>`. Jobs restart fresh without catch-up. On
storage errors, affected jobs skip unclaimed runs and retry storage with
backoff from 1 to 60 seconds. After three consecutive failures each job
tries to alert its destination once per outage. The retry timer continues
even if that alert is delayed. `/jobs` shows completed outcomes while the
journal is being retried. When a configured channel cannot load at startup,
its jobs and private reminders stay unclaimed. Restore the channel and
restart to resume under the normal catch-up and access rules.

A schedule's optional `permission_mode` can restrict its agent. Unattended
`ask` prefers one-time rejection and reports skipped operations. If the
agent aborts the turn, the failure notice includes the count. Scheduled
prompts time out after `timeout_secs` (60–86400, default 3600), starting
when picked up from the queue. Agent-created prompts also get 3600 seconds.
A timeout uses the same cancellation and possible worker restart as `/stop`.
A final line containing just `[SILENT]`
suppresses delivery, including media. The transcript is kept. Ordinary chat
does not interpret this marker. Failures trigger a short notification to
`deliver`, at most once per reason per day and at least an hour apart until
success. Three consecutive full queues trigger a warning. Delivery errors
are recorded in `/jobs` without another send to the same destination.

The optional gate runs as argv in the agent workspace with configured
channel secrets removed from its environment. After 60 seconds the daemon
terminates the gate process group. Exit 0 queues the
prompt; other exit codes silently mark it `gated`. The agent and delivery
target are explicit: use an enabled channel and a real peer or group ID.
Jobs share the interactive session queue, skip overlapping runs and stop
with the daemon. Delivery depends on the platform allowing proactive sends.

## Storage recovery

Use `/status` for chat, history and channel warnings, `/jobs` for scheduled
claims, `/reminders` for private tasks and `/last` for failed DM replies.
[Storage failures and recovery](docs/storage.md) describes what is kept,
what retries automatically and when to repair a file before restarting.
Storage warnings appear once per incident in chat. Scheduled messages
omit these notices. Use `/status` to see ongoing problems.
If automatic loading fails, the worker can start a fresh session and
warn about lost context. A failed `/resume` keeps the current session.
Missing approval, incomplete turns and empty
agent responses also get an explanation. Check the result before retrying
an operation. Failed local replies are counted per channel in `/status`.

## Raspberry Pi with runit

Budget about 20 MiB for both quote caches and the 4,096-entry deduplication
table, plus headroom for the allocator, media transfers and agent processes.
In a 64-bit Linux test, live allocations at first fill were about 1.1 MiB
with short text and 14 MiB with 1,024-byte IDs and four-byte characters.
Longer platform IDs in the deduplication table can use more. Sessions and
peer context grow with the number of admitted chats. Use a short allowlist
on small systems.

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

## Local checks

With the Rust 1.88 toolchain, rustfmt, Clippy and cached dependencies
(`cargo fetch --locked`), run the following checks.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
RUST_TEST_THREADS=2 cargo test --locked --offline
```

Tests use loopback HTTP/WebSocket servers and a Rust mock agent. No live
accounts or installed agent are required.
