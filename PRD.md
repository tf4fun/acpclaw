# acpclaw — Product Requirements Document (PRD)

## 1. Vision & Positioning
`acpclaw` is an ultra-minimal, self-hosted personal multi-agent gateway inspired by NanoClaw's simplicity and `attyd`'s ACP architecture:
- **Unified ACP core**: Speaks Agent Client Protocol (ACP, stdio NDJSON) so any ACP-capable backend (`opencode acp`, `hermes-acp`, etc.) plugs in identically.
- **Directory-as-Agent (`home_dir`)**: No Docker/containers. Each agent is isolated by its own `home_dir` (`cwd` + workspace files + memory/instructions + persisted session state).
- **Always-resident workers**: Spawn configured ACP workers on startup and keep them resident; auto-restart with exponential backoff on unexpected exit and resume session via `session/load` (falling back to `session/new` if load fails). No idle eviction state machine.
- **Minimal IM surface**: Only two native channels — **QQ Bot (official API v2 WebSocket)** and **Weixin / WeChat (Tencent iLink Bot HTTP long-poll)** — plus a local **CLI / stdio dry-run or mock test harness** for offline E2E verification.
- **Target runtime**: Single lightweight Rust binary (`edition = "2024"`, `rust-version = "1.88"`), low RAM footprint suitable for Raspberry Pi 4 / Pi Zero 2 W (Void Linux aarch64), reusing the exact crates already cached in `/home/xxl/workspace/attyd/Cargo.toml` where possible (`agent-client-protocol` rev `754d5aa1ce2cfa54ba2c2a6d3edc7e7b6bce28eb`, `tokio`, `reqwest`, `async-tungstenite`, `serde`, `serde_json`, `clap`, `tracing`, `anyhow`, `uuid`, `base64`).

## 2. Core User Flows
1. **Configuration (`acpclaw.toml`)**:
   - Global settings: log level, state directory (default `~/.local/state/acpclaw`), optional default agent name.
   - `[[agents]]`: `name`, `home_dir`, `command` (e.g. `["opencode", "acp"]`), optional `env`, optional `model`, optional `permission_mode` (`auto_approve` | `deny_all`, default `auto_approve` for personal single-user host with explicit config knob), optional `routes` binding specific IM channels/peers to this agent.
   - `[channels.weixin]`: `enabled`, `base_url` (default `https://ilinkai.weixin.qq.com`), `token` / `token_env`, `account_id`, `allow_from` (optional allowlist of peer IDs), `default_agent`.
   - `[channels.qqbot]`: `enabled`, `app_id` / `app_id_env`, `client_secret` / `client_secret_env`, `allow_from` (optional allowlist), `default_agent`.
2. **CLI Commands**:
   - `acpclaw run --config <path>`: Starts the daemon, spawns all configured resident ACP workers, starts enabled IM channels, and bridges messages until `SIGINT`/`SIGTERM` (graceful shutdown of child processes).
   - `acpclaw weixin-login --config <path>`: Runs WeChat iLink QR login (`get_bot_qrcode` + poll `get_qrcode_status`), prints QR URL / ASCII QR to terminal, and saves credentials to state dir (`0600`).
   - `acpclaw check --config <path>`: Validates config, verifies `home_dir` paths and agent binaries exist.
3. **Message Routing & Serialization**:
   - Inbound message (`channel`, `chat_type` dm/group, `peer_id`, `chat_id`, `msg_id`, `text`, optional `reply_context` such as WeChat `context_token` or QQ `msg_id`/`msg_seq`).
   - Deduplicate inbound messages by `(channel, msg_id)` within a bounded TTL cache.
   - Route `(channel, chat_id / peer_id)` → target `agent` (explicit route match first, else channel `default_agent`, else global `default_agent`).
   - Serialize turns per `(agent, chat_key)` queue so concurrent messages don't interleave prompts; collect streamed agent text chunks until turn completion, then deliver chunked replies back to the originating channel (splitting messages cleanly at channel max length, e.g., 2000–4000 chars).
   - Built-in slash commands handled in the router before hitting ACP:
     - `/new` — start a fresh ACP session for this `(agent, chat_key)` and persist new `session_id`.
     - `/stop` — send ACP `session/cancel` for the in-flight turn.
     - `/status` — report agent name, worker PID/uptime, active `session_id`, and queue state.
4. **WeChat iLink Resilience**:
   - Persist `sync_buf` (`get_updates_buf`) and per-peer `context_token` on disk (`0600`) so restarts do not replay old messages or lose reply tokens.
   - If `sendmessage` returns stale-session `-14` or `-2` (`prepare failed` / `unknown error`), retry once without `context_token` and surface a clear warning if still rejected.
5. **QQ Bot Resilience**:
   - Fetch and cache `AppAccessToken` (`POST https://bots.qq.com/app/getAppAccessToken`), proactively refresh before expiry.
   - Maintain WebSocket Gateway (`GET /gateway` → Hello op 10 → Identify op 2 / Resume op 6 → Heartbeat op 1 / ACK op 11) with exponential reconnect backoff.
   - Handle `C2C_MESSAGE_CREATE` (DM) and `GROUP_AT_MESSAGE_CREATE` (group @mention, stripping leading `@bot` whitespace) and reply via `/v2/users/{openid}/messages` or `/v2/groups/{group_openid}/messages` with incrementing `msg_seq`.

## 3. Non-Goals (Keep It Minimal!)
- NO Docker / container orchestration / VM sandboxing.
- NO Web UI / dashboard / HTTP admin server (use `attyd` for web UI).
- NO idle worker eviction / hibernation.
- NO media transcoding/STT/TTS in v0.1 (text-first; clean extension point for media later).
- NO bloated plugin framework or 10+ IM channels.

## 4. Quality & Verification Bar
- Clean modular Rust codebase under `src/` with `#![deny(warnings)]` compatibility and `rust-version = "1.88"`.
- Zero unverified guesses on ACP or IM wire formats (refer to `docs/IM_PROTOCOLS.md` and `/home/xxl/workspace/attyd/src/agent_process.rs`).
- Comprehensive automated tests (`cargo test`):
  - Unit tests for config parsing, routing, deduplication, message chunking, slash commands, state persistence.
  - Integration test with a **mock ACP worker** (real child process speaking ACP stdio NDJSON) verifying resident startup, prompt → streamed reply, `/new`, `/stop`, and crash auto-restart + `session/load`.
  - Integration tests against local mock HTTP/WebSocket servers for both **WeChat iLink** (long-poll + context_token echo + stale-session fallback) and **QQ Bot** (token fetch + WS Identify/Heartbeat/Dispatch + REST reply).
  - Live smoke check against real `opencode acp` on Pi4 if available.
