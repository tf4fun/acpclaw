# 0.6.0 (unreleased)

- **`/clear` no longer removes anything.** Use `/queue clear` to remove
  your pending DM jobs and `/new` to start a new session.
- Added command aliases, per-chat `/verbose`, `/model reset`,
  `/queue rm N` and one-time OpenClaw approval syntax.
  `/model default` selects the agent's `default` ID if advertised,
  otherwise it resets the override.
- Attachment-only messages wait up to five seconds for a caption.
  Each new attachment restarts the timer, up to three intervals total.
  Use `/stop` to cancel the waiting batch or set `attachment_wait_secs = 0`
  to skip the wait. Adjacent messages
  from one sender waiting behind a turn can share a prompt.
- Experimental `[channels.weixin] tool_progress = true` sends tool categories
  in DMs. It defaults to off. Remove this key and `attachment_wait_secs`
  before downgrading to 0.5.x.
- Use `/resume` (alias `/sessions`) to list previous sessions in a private,
  non-shared chat and `/resume 1` to return to the latest. Requires ACP
  `session/load`. First prompts stopped after dispatch count as used,
  including during a graceful shutdown.
  Previews use the reminder time zone and prefer the sender's own text.
  Older session files still load. Back up `sessions.json`
  with the daemon stopped before downgrading. 0.5.x reads the current
  session but discards the previous IDs, previews and initial model on rewrite.

# 0.5.1 (2026-12-27)

- By default chats get the last step with text after a tool call. A hint
  appears when an omitted step has more text than the final answer.
  Files from every step are still sent. Replies cut
  off by an output or request limit stay whole, and transcripts and
  `/recall` keep every step.
- New `/full` command shows the latest shortened reply in this chat in full.
- Failed attachments no longer prevent later files from being sent. The
  reply lists skipped files separately from those with uncertain delivery.
- New `[[agents]].reply_mode`. `"final"` is the default. Set `"all"` to
  restore the 0.5.0 behavior. Remove the key before returning to 0.5.0.

# 0.5.0 (2026-12-27)

## Upgrade notes

- **Weixin access changes.** If you omit `allow_from` with a saved QR login,
  only the scanner can use the bot on next startup. Others who relied on
  the old open default will be refused. List every trusted ID to keep their
  access. Explicit tokens and logins without a scanner ID still default to
  open access, as does QQ. Run `acpclaw check` to see the effective policy.
- On either channel `allow_from = ["*"]` opens chat to everyone without
  granting approval, recall or tool write privileges. `[]` denies everyone.
  Both `check` and `run` warn when a channel is open, particularly with
  `auto_approve`. A denied sender cannot populate new quote or context entries.
- Only one daemon may use a state directory. Slow local commands no longer
  block the other channel. Expired Weixin polling pauses for one hour.
  Long QQ responses can require proactive messaging after the reply limit.
  Typing refreshes every five seconds on Weixin. A JSON text-send response
  with HTTP success and no error codes also counts as success.
- QQ re-identifies after invalid sessions and suspends its gateway on
  non-retryable close codes until restart. A single 60-second DM typing
  notification, approvals and attachments count towards the reply budget.
  After four DM or five group replies the gateway attempts proactive
  delivery, subject to account limits. Native Markdown falls back to plain
  text only on explicit rejection, to avoid duplicate sends.
- Gate commands have a 60-second timeout and no longer inherit channel
  secrets. Cancelled turns cannot approve new permission requests.
- **Scheduled prompts now have a time limit.** Version 0.4 had no execution
  deadline. After one hour by default the gateway cancels the turn.
  An unresponsive agent can be restarted, interrupting its other chats.

### What stays the same with a 0.4 config

Sessions still default to `per_chat`, ACP requests to `auto_approve` and
Markdown to `strip`. The waiting queue still holds 32 turns per session.
Deduplication still covers up to 4,096 messages for ten minutes. Cron stays
on UTC. Daily reminders use Asia/Shanghai (UTC+8 for current dates).
Interval jobs start after one period, retain their cadence and skip
overlapping slots. Tools, memory saving on reset, inbox cleanup and cron
catch-up are all opt-in.

## Configuration

| Setting | Default and effect |
| --- | --- |
| `timezone` | Unset means UTC for cron and Asia/Shanghai for reminders. Set an IANA name to use one clock for both and their displays. |
| `[[schedules]].timezone` | Overrides the global cron clock for this job. |
| `[[schedules]].catch_up_secs` | Cron only, 0 by default, maximum 86400. Only the latest missed occurrence can run. |
| `[[schedules]].timeout_secs` | 3600 seconds from pickup. Accepts 60–86400. Prompts created by agents always use 3600. |
| `[[schedules]].permission_mode` | Inherits the agent policy. Overrides may only tighten it. Unattended `ask` skips operations that require approval. |
| `[[agents]].tools` | `false`. Offer stdio MCP `schedule` and `send_file` to supported agents when enabled. |
| `[[agents]].save_memory_on_new` | `false`. Ask a used session to save durable notes before reset. |
| `[[agents]].inbox_retention_days` | `0` keeps downloads. Positive values enable age-based cleanup at startup and daily. |

## Scheduling and interaction

- Both cron and interval jobs now persist claims before dispatch in
  `schedules.json`. Failure notices to `deliver` are throttled across
  restarts, once per reason per day and at least an hour apart until
  success. A full queue alerts after three consecutive failures.
  A delivery failure is visible in `/jobs`. Missed local times
  run at the next valid minute. Repeated times run only once. A final
  `[SILENT]` line suppresses scheduled delivery and preserves the transcript.
  The scheduled prompt explains this convention to the agent.
  `/jobs` reports configured jobs. `/reminders` and `/cancel` manage both
  manual reminders and tasks created in a DM through the optional tool.
  Cancellation also removes a due task still waiting in the chat queue.
  Reminders in different chats can run concurrently (up to eight).
  Line separators and direction controls are filtered from reminder text.
- A damaged schedule journal is backed up and starts fresh. Storage
  failures retry automatically. `/jobs` reports recovery and skipped claims.
  `/reminders` explains unconfirmed or failed tasks. One-shot prompts
  refused before pickup retry twice on a full queue, then alert the sender.
- Weixin voice transcripts and Weixin and QQ quotes add context to prompts.
  Only typed message text can issue commands. Capable agents receive inline
  images in addition to the saved paths. Malformed attachments still
  prevent command parsing and failed downloads are reported. Only admitted
  messages can add to incoming quote caches. Each channel caches 32 chats,
  50 summaries per chat and 500 characters per summary. Quotes with message
  or chat IDs over 1,024 bytes are skipped. Deduplication keeps full IDs.
- `strip` preserves more code, glob patterns and underscores. File delivery
  rejects links and traversal outside the workspace. Downloads are published
  only after the full attachment has been written.
- Approval notices prioritize commands, mark line breaks and flag omissions.
  Masking covers literal values only. Secrets with special characters
  may be visible. `/deny` and unattended `ask` prefer one-time rejection.
  A missed approval is explained without sharing the code or tool details.
  A stalled initialization
  retries after 30 seconds. If an agent ignores cancellation for three
  seconds, restarting its worker interrupts other active chats on it.
- Retired model overrides fall back to the configured or agent default
  with a notice. Invalid configured models still fail. `/status` shows
  channel state, elapsed time, active plan step and available usage.
  Failed session loads that start a fresh session are disclosed. Empty,
  agent-cancelled and interrupted replies get an explanation. Incomplete
  text cannot trigger a file send or silently complete a scheduled job.
  Text stopped by an output or request limit is logged and can be recovered
  with `/last` if DM delivery fails.
- `/recall` searches older history in reverse within a time and byte
  budget. New transcript headers include chat and sender IDs. Existing
  notes and historical files are preserved.

## Storage and service availability

- `/status` reports channel retries, local reply failures, unavailable tools,
  storage and cleanup issues. Chat reports storage faults once per incident.
  `/last` shows the saved time and warns if clearing the reply fails.
  [Recovery guide](docs/storage.md).
- Unreadable session state no longer prevents chat. The original file
  is kept and the daemon uses in-memory sessions until repair and restart.
  Failed writes are retried on subsequent updates. Memory, transcript and
  optional MCP errors are isolated from normal chat.
- Use regular files for saved logins. Memory and history can use links
  to a trusted notes directory. `/recall` names any skipped linked directories.
  New memory and history directories are private.
  `init-agent` warns if the history directory cannot be prepared. A broken saved login disables only Weixin if QQ can
  run independently. A daemon with no usable channel still fails to start.
  Unused login files no longer block startup.

## Compatibility and downgrade

0.5 reads 0.4 TOML, session and reminder JSON, and Markdown logs. Stop the
daemon and back up the config, state directory and workspaces before upgrading.
These can contain tokens and private conversation text.

Before returning to 0.4, stop 0.5. Restore compatible TOML or remove the
new keys and replace wildcard access with an explicit owner list. Set
Weixin `allow_from` explicitly to retain scanner-only access in 0.4.
New `reminders.json` fields are incompatible with 0.4. Restore a compatible
copy and reconcile pending and already-delivered tasks before starting it.
0.4 ignores `schedules.json` and cannot enforce the newer claims. Restoring
an older snapshot can replay previously delivered work.
