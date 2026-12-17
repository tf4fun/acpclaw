# acpclaw design

One Tokio process runs one resident stdio child per agent and one receiver per
enabled channel. An agent's `home_dir` is its workspace, not a security sandbox.
Workers stay up even when all chats are quiet.

## Configuration and entry points

`main.rs` parses `run`, `check` or `weixin-login` with `--config` (default
`acpclaw.toml`). `config.rs` defines the strict TOML schema; see
[`acpclaw.example.toml`](acpclaw.example.toml).

| Scope | Fields and rules |
| --- | --- |
| Root | `log_level` (info), `state_dir` (`~/.local/state/acpclaw`), optional `default_agent`, nonempty `agents`. Expand `~/`; resolve relative paths against the config file. |
| `[[agents]]` | Unique nonblank `name`, distinct existing `home_dir`, nonempty `command` argv (no shell), optional `env` string map, `model`, `permission_mode` (`auto_approve` by default or `deny_all`), `routes` array. Resolve executables using the child's cwd and effective PATH. |
| Both channel tables | `enabled` defaults false. Optional `default_agent` and `allow_from` (peer IDs; omitted allows all, empty denies all). All agent references must resolve. |
| `[channels.weixin]` | `base_url` defaults to `https://ilinkai.weixin.qq.com`. Use `account_id` with `token` or `token_env`, otherwise the saved login and its optional returned base URL. An account selector must match saved credentials. |
| `[channels.qqbot]` | `app_id` or `app_id_env`, `client_secret` or `client_secret_env`. |

Each literal/environment pair is mutually exclusive. Resolve configured secrets
only for enabled channels; never log secret values. `check` validates locally
without spawning, contacting servers or writing state. `weixin-login` needs only
parsed config, a valid base URL and writable state; it can bootstrap a disabled
channel. `run` validates, opens state, starts all workers and wires receivers
and router. Require at least one enabled channel for `run`.

## Message path

1. `channels/{weixin,qqbot}.rs` normalize text into `types::InboundMessage`
   on a bounded Tokio mpsc. `ChatKey = (channel, chat_type, chat_id)`; DM
   chat ID equals peer ID, group chat ID identifies the group, not its sender.
2. `router.rs` checks channel and sender, ignores empty text, and deduplicates
   `(channel, msg_id)` in memory (10 minutes, 4096 entries, oldest first).
   A route requires `channel` and exactly one of `chat_id` or `peer_id`.
   Match chat first, then peer, channel default, global default; reject duplicate
   selectors at validation. Drop unmatched messages.
3. Maintain a FIFO per `TurnKey = (agent, ChatKey)` with one active job and
   up to 32 waiting. Reply busy on overflow. The receiver never awaits a
   long-running turn. Different keys progress independently. Release an empty
   queue after its last job; keep the worker and session.
4. Match exact trimmed commands. `/new` is a FIFO barrier: create and persist
   a fresh session before acknowledging. `/stop` bypasses the FIFO to cancel
   only the current prompt, leaving queued jobs intact. `/status` immediately
   reports agent, phase, PID, uptime, session ID, active state and waiting
   count. Unknown commands are ordinary text.
5. A job includes ordered delivery through the originating `Channel::send`.
   Split completed text on Unicode scalar boundaries, preferring whitespace
   without losing characters (Weixin 2000, QQ 4000). Reuse the inbound reply
   context; derive missing context from peer state or inbound message ID.
   Number QQ chunks from 1 per inbound ID. On delivery failure stop the
   remaining chunks, log a redacted error and advance the queue.

## Resident ACP lifecycle (`acp.rs`)

- `WorkerPool` returns stable `ResidentWorker` handles. Each supervisor spawns
  argv in `home_dir` with env overrides, piped stdio, `kill_on_drop` and a
  Unix process group. Drain stderr independently. Follow `attyd`'s
  `ConnectTo<Client>` pattern: bridge UTF-8 NDJSON with `Lines::new` (flush
  each line); drive transport, SDK and child wait concurrently. Drain accepted
  frames on EOF. Use pinned SDK 2.0.0, `Client.builder().on_receive_dispatch`
  and `connect_with`; initialize with `InitializeRequest::new(ProtocolVersion::V1)`.
- On first use per child generation, `session/load` the stored SDK `SessionId`
  if supported. Ignore replay updates. If absent, unsupported or rejected,
  `session/new` with absolute workspace cwd. `/new` always skips load.
  Apply configured model via the advertised model config option or report an
  explicit unsupported-model error. Persist a new ID before publishing it.
- Register a collector by session before `session/prompt`; append only live
  `SessionUpdate::AgentMessageChunk` text in order. Resolve `TurnResult` on
  prompt response. Process dispatch and `session/cancel` notifications while
  requests are pending; never hold a worker-wide lock across a prompt.
  Keep the slot until cancellation completes. For `session/request_permission`
  select an offered `AllowOnce` (else `AllowAlways`) for auto approval or
  `RejectOnce` (else `RejectAlways`) for denial; return cancelled if unavailable.
- Unexpected exit, transport failure or failed initialization: reap, discard
  generation-local collectors and loaded IDs, fail active turns without
  replaying prompts, then restart after 1, 2, 4, …, 60 seconds (reset after
  60 seconds healthy). Queued jobs wait for readiness; resume lazily on use.
  On SIGINT/SIGTERM stop ingress and new jobs, cancel prompts, interrupt
  backoff, close stdin, allow one second, then kill and reap remaining children.

## State (`state.rs`)

Single daemon writer; run login with the daemon stopped. Under `state_dir`
(`0700`), store `sessions.json` (array of `SessionRecord` with structured
keys), `weixin-credentials.json` (`WeixinCredentials`) and `weixin-sync.json`
(map of account ID to `WeixinSync { sync_buf, context_tokens }`). Never use
external IDs in paths. Load missing files as empty; report malformed JSON.
Serialize updates per file, write a unique same-directory `0600` temp file,
sync, rename, sync the directory and publish the snapshot. No durable turn
queue or exactly-once delivery guarantee.

## Channel boundaries

`channels/mod.rs` exposes `Channel::{kind,max_chars,run,send}`. Share one
instance for receiving and replying. Follow [verified payloads](docs/IM_PROTOCOLS.md).

- **Weixin:** QR ticket → print URL → poll to confirmation/expiry. Long-poll
  from saved cursor; timeout preserves it. Save cursor and latest peer tokens
  together after batch handoff. Prefer latest token on send. Retry stale `-14`
  or matching `-2` once without token; bound other rate-limit retries.
- **QQ:** share a token cache refreshing below 120 seconds. Discover gateway,
  Hello → Identify/Resume, heartbeat with last sequence, monitor ACK, reconnect
  with capped backoff and clear invalid sessions. Map C2C and group mentions
  to DM/group; reply by REST using chat ID and original message ID.
