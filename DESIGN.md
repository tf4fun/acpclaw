# acpclaw 0.5 design

A single Tokio daemon connects Weixin long polling and the QQ WebSocket
gateway to one resident ACP stdio process per configured agent. The daemon
owns admission, scheduling and IM delivery. Each agent runs with the OS
privileges of the service account and has its own working directory.

## Startup and ownership

- `init-agent` creates missing workspace files. `weixin-login` saves the QR
  login locally. Stop the daemon before changing accounts.
- `check` and `run` validate the strict [TOML schema](acpclaw.example.toml),
  agent directories and executables. Paths resolve relative to the config.
  The selected Weixin login, endpoint and effective sender policy are
  resolved together once. `check` does no network I/O and writes no state.
- An explicit `allow_from` wins, including `[]` for nobody. Omitting it
  on a saved Weixin QR login with a scanner ID admits only that scanner.
  Omission on QQ, with explicit Weixin tokens or with an unknown scanner
  admits everyone. `["*"]` explicitly opens either channel. Both commands
  warn about open channels and the default `auto_approve` policy.
- `run` needs at least one enabled channel. It keeps an exclusive lock on
  `state_dir/daemon.lock` until shutdown. Workers and gate commands have
  channel secret environment variables removed. Agents may have their own
  explicit environment overrides.

## From inbound message to reply

1. Channel adapters normalize events into a bounded queue. A `ChatKey`
   identifies a channel, DM or group, and chat ID. Sender identity is
   independent. Quotes are separate context. Weixin voice transcripts
   receive a fixed prefix and replace the audio download. Filenames, quotes
   and voice transcripts cannot issue slash commands.
2. The router checks the effective sender policy and deduplicates recent
   message IDs per channel (10 minutes, 4,096 entries). Routing precedence
   is chat ID, sender ID, channel default, then global default. An unmatched
   message is dropped. Attachment downloads wait for admission and dequeue.
3. A `TurnKey` combines an agent with a chat. `session_scope = "shared"`
   substitutes one internal key for all chats on that agent. This shares
   history, model selection and session controls. Each job retains the real
   origin for replies, approvals, tools and transcript metadata.
4. Each key has one active job and up to 32 waiting messages. An attachment
   may wait for a caption in the same FIFO. Pickup combines adjacent inputs
   only within one chat and sender, keeping command and timer boundaries.
   The last input supplies the reply context. `/new` and `/model`
   run in order. `/stop` bypasses the queue. Queue management commands are
   restricted to the caller's own DM jobs. `/status` shows channels,
   elapsed time, queue depth and available usage. A live plan step is
   visible in its originating chat. Local replies reserve their order per
   chat and use separate channel budgets of 128 pending and 8 active sends.
5. A worker registers a collector before sending `session/prompt`.
   Only live agent text chunks contribute to the final answer. Message
   IDs and tool boundaries keep distinct replies and `MEDIA:` directives
   on separate lines. New tool calls also mark steps. With the default
   `reply_mode = "final"` the router sends the text after the last step
   and keeps the rest in memory for `/full`, one reply per chat for up to
   32 chats. The transcript precedes scheduled silence
   detection, gateway notices, attachment extraction and formatting.
   A limit with partial output adds the stop reason, counts as session
   use and bypasses both silence detection and attachment extraction.
6. Delivery splits on Unicode character boundaries, preferring whitespace.
   Weixin accepts 2,000 characters per chunk and QQ 4,000. QQ typing,
   approvals, tool sends and final messages share the original message's
   sequence. After four DM or five group replies, use proactive delivery.
   Failed interactive text can be retrieved with [`/last`](docs/outbox.md).
   See [IM payloads and reconnect rules](docs/IM_PROTOCOLS.md).

## Worker lifecycle and permissions

The supervisor starts argv directly in the workspace and manages a process
group. A stable handle survives child restarts. The pinned ACP SDK connects
over newline-delimited JSON. The supervisor drains stderr independently,
limits initialization to 30 seconds and retries failures after 1, 2, 4, …
60 seconds. A healthy minute resets the delay.

On first use, load the persisted session if supported, falling back to a
new session. Apply the advertised model selector. A retired saved override
is cleared with a notice on a later visible reply. An invalid configured
model remains an error. Persist new IDs before publishing them.

The per-key lock covers setup, the prompt and transcript writes. A turn's
cancellation token survives startup and backoff. `/stop` cancels setup or
sends `session/cancel` and allows three seconds for a response. A stuck
agent loses its connection and is restarted. Other active sessions on
that process fail too. Queued jobs wait for readiness. Active prompts are
never replayed. SIGINT or SIGTERM interrupts backoff and channel waits,
cancels work, closes stdin and reaps workers.

`permission_mode` defaults to `auto_approve`. `deny_all` selects a denial.
[`ask`](docs/approvals.md) requires an eligible named sender in the same
DM, a one-time code and a response within 60 seconds. Tool updates are
merged by ID within the turn. Summaries are bounded, sanitized and masked
on a best-effort basis. A cancelled turn grants no permissions. Only
operations for which the agent requests ACP permission pass this check.

## Schedules and reminders

Configured jobs have a fixed agent and destination. The cron clock uses
the job zone, then the global zone, then UTC. Daily reminders use the
global zone or Asia/Shanghai. Local times in a gap advance to the next
valid minute. Repeated times use the earlier occurrence. Cron catch-up
is opt-in, bounded to one day, and selects only the latest occurrence.
A new expression or zone starts a new baseline. Interval jobs wait one
period at startup. Gate argv runs in the agent workspace with a 60-second
limit and process-group cleanup.

A job records its claim **before** starting external work. An unfinished
claim is reported as interrupted after restart. Each occurrence has at
most one automatic attempt, so a crash can lose a delivery. Dynamic
[reminders and agent-created tasks](docs/reminders.md) share one writer,
quota and ID space. The writer persists a claim and advances recurrences
before dispatch. It rechecks channel access and routing for due items.
Jobs for enabled channels that failed to load remain unclaimed.

A malformed schedule journal is preserved under a unique backup name and
replaced with a fresh baseline. Storage errors pause the affected job with
exponential backoff. A failed claim is skipped. An outcome write can be
retried without repeating the action. Status shows the outcome during
this retry. Storage alerts use a nonblocking enqueue. The reminder writer compares the
last committed bytes before writing or resuming after errors.

Scheduled prompts use the same FIFO as chat and have a one-hour execution
limit by default (`timeout_secs` for configured jobs). Only one-shot
prompts refused by a full queue before pickup retry after 5 and 15 seconds.
Permissions can only tighten. Unattended `ask` prefers an unambiguous
`reject_once`, counts skips and reports agent-initiated aborts as failures. A standalone final `[SILENT]` line suppresses the whole reply.
Failure notices are rate-limited and persisted before sending. Delivery
failure does not trigger a second message to the same destination.

## Optional MCP tools

With `tools = true`, session creation and load advertise the daemon's
resolved executable with argument `mcp`. The agent starts that stdio
relay. It forwards bounded requests to `state_dir/mcp.sock`, mode `0600`.
The daemon handles initialization, ping, tool listing and calls. Limits are
64 KiB per message, 16 simultaneous connections and 60 seconds per call.
The relay discards excess input through the newline, reports a per-request
error on oversize or socket loss, and never replays an ambiguous call.

A random environment token belongs to one live ACP session and expires
on replacement or process change. During a prompt, a scoped handler binds
the token to the actual sender and chat. Tool arguments cannot select a
destination. Writes require a named sender and, for shared sessions, one
named owner on every enabled channel. `schedule` is DM-only. `send_file`
uses the same workspace checks and reply sequencing as final attachments.
Scheduled and memory-save turns receive no handler. These checks protect
against accidental misrouting. An untrusted same-account process can
access local files and other processes.

## Persistent data

The state directory is private (`0700`). State writers serialize changes
and replace JSON via private temporary files and file sync. Rename commits
the change. A directory sync failure then warns about possible data loss on
power failure. External IDs never become state filenames.

| File | Contents |
| --- | --- |
| `sessions.json` | Structured turn key, ACP session ID, optional model and empty-session marker |
| `weixin-credentials.json` | Login token, account, scanner ID and optional endpoint |
| `weixin-sync.json` | Cursors and context tokens per account |
| `schedules.json` | Configured schedule baselines, claims, outcomes and alert history |
| `reminders.json` | Personal reminders, dynamic prompts, recurrence and failure state |
| `outbox.json` | Bounded, short-lived failed DM replies |

The workspace holds plaintext memory and UTC conversation logs shared by
all chats on the agent. Missing templates are created without replacing
edits. Template creation, memory reads and history appends follow links
to the owner's notes. Search and outbound attachments skip links.
A new session gets a bounded memory preamble. Optional
`save_memory_on_new` gives a used session up to 120 seconds to update
notes before reset. [`/recall`](docs/recall.md) searches in reverse order
under a time and byte budget and requires a single owner.

Downloads go to `.inbox`. Capable agents also receive up to four inline
images of at most 5 MiB each. Optional retention scans only direct regular
files at startup and daily. Outbound media is opened relative to pinned
workspace directory descriptors. Symlinks, multiple hard links, parent
traversal and files over 25 MiB are rejected.

See the [change notes](CHANGELOG.md) before upgrading or restoring state.
