# Implementation handoff — muse-ember-1.1-free

Execute M1 → M2 → M3. Follow [DESIGN.md](DESIGN.md) and the public signatures
in `src/`. Replace the corresponding Phase 0 stubs in each milestone. Use
offline fixtures: no personal credentials, installed agent or live service
required by tests. Keep Rust 1.88 support and the pinned SDK revision.

## M1 — Local core and `check`

**Files:** `src/config.rs`, `src/state.rs`, `src/router.rs`, `src/main.rs`,
`tests/check.rs`, `Cargo.toml`, `Cargo.lock`. Put unit tests next to their code.
Add dev dependencies `tempfile = "3.20"` and Tokio `test-util`.

1. Implement `Config::load` and `Config::validate` for `AgentConfig`, `Route`,
   `PermissionMode`, `Channels`, `WeixinConfig`, `QqbotConfig`. Use
   `toml::from_str`, canonical workspace paths and executable checks. Validate
   log level, URL, routing references, credentials and env lookup as specified
   in DESIGN. Share secret resolution with M3. Wire `check` to a clear success
   message or nonzero exit with field-specific errors. Keep login bootstrap
   independent of agent validation.
2. Implement `state::open` and private `JsonStore: StateStore`:
   `session/save_session`, `credentials/save_credentials`, `sync/save_sync`.
   Use `SessionRecord`, `WeixinCredentials`, `WeixinSync` exactly as defined.
   Keep read snapshots in memory and serialize atomic writes off the async
   executor. Never overwrite malformed state with empty defaults.
3. Implement `route`, `parse_command`, `chunks`, `router::build` and a private
   `Router::run` implementation. Add private TTL cache and per-`TurnKey`
   FIFO tasks. Dispatch through `WorkerPool::worker` and `ResidentWorker`;
   format command responses, completed text and errors into sequenced
   `OutboundMessage`s. Stop and join tasks on cancellation. Use fake
   `WorkerPool`, `ResidentWorker` and `Channel` implementations for tests.

**Acceptance:** `cargo check --locked` (zero warnings), `cargo test --locked`
including `cargo test --locked --test check`. Verify:

- Example parses; defaults, relative paths, disabled channels, invalid argv,
  missing/non-executable binaries, missing directories, invalid secret pairs,
  bad defaults and ambiguous routes. Exercise CLI success and failure.
- Reopen all three files; verify `0600`, concurrent saves without lost keys,
  account isolation, malformed JSON and failed replacement preserving old data.
- Allowlist and route precedence, group sharing, duplicate IDs across channels,
  TTL expiry and capacity, Unicode boundaries and lossless concatenation.
  Block a fake prompt: same-key FIFO and `/new` wait, other chats advance,
  `/stop` and `/status` respond immediately. Check queue overflow and QQ sequence.

## M2 — Resident ACP pool

**Files:** `src/acp.rs`, `src/acp/transport.rs`, `src/acp/worker.rs`,
`tests/acp_worker.rs`, `tests/fixtures/mock_acp.rs`, `Cargo.toml`, `Cargo.lock`.
Add Unix `rustix = { version = "1.1", features = ["process"] }` for group cleanup.

1. Implement `acp::start`, `WorkerPool::{worker,shutdown}` and one supervisor
   per `AgentConfig`. Expose stable handles implementing
   `ResidentWorker::{prompt,new_session,cancel,status}` and update
   `WorkerStatus`/`WorkerPhase` across restarts. Use a separate control path
   for cancellation. Interrupt startup/backoff on shutdown.
2. In `transport.rs` implement `ConnectTo<Client>` using `Channel`, `Lines`
   and SDK `BoxFuture` as in the read-only `attyd/src/agent_process.rs`.
   Drive child wait, stderr drain and transport together. In `worker.rs`
   use `Client.builder()`, typed v1 `InitializeRequest`, `NewSessionRequest`,
   `LoadSessionRequest`, `SetSessionConfigOptionRequest`, `PromptRequest`
   and `CancelNotification`. Handle `SessionNotification` and
   `RequestPermissionRequest` during requests. Map prompt completion to
   `TurnResult`, persist IDs through M1 and follow DESIGN's recovery policy.
3. Compile the std-only fixture with `rustc --edition=2024` into a test temp
   directory. Drive a real child over NDJSON, record received methods/IDs,
   script replay, permission requests, blocked prompts, rejection and crashes.
   Exercise M1 router commands via a capturing channel. Use bounded timeouts.

**Acceptance:** `cargo check --locked` (zero warnings), `cargo test --locked`
including `cargo test --locked --test acp_worker`. Assert:

- Startup before first message, correct cwd/env/initialize, PID reuse, split
  UTF-8 output, ordered text only, separate concurrent sessions, model setting
  and both permission policies (including missing choices).
- `/new` changes persisted ID; `/stop` sends cancel before prompt completion;
  `/status` reports the live child. Crash fails an active turn once, changes
  PID, reloads persisted ID without echoing history and falls back to new on
  rejected/unsupported load. Test capped backoff/reset and shutdown with no
  respawn or surviving child.

## M3 — IM adapters and daemon

**Files:** `src/channels/weixin.rs`, `src/channels/qqbot.rs`, `src/main.rs`,
`tests/weixin.rs`, `tests/qqbot.rs`, `tests/daemon.rs`, `tests/support/mod.rs`,
`README.md`, `Cargo.toml`, `Cargo.lock`. Add dev `axum = { version = "0.8",
features = ["ws"] }` for loopback servers. Reuse the M2 fixture.

1. Implement `weixin::login`, `weixin::build` and `Weixin: Channel`
   (`kind`, `max_chars`, `run`, `send`). Follow
   [IM_PROTOCOLS §1](docs/IM_PROTOCOLS.md) for headers, body wrapper, QR URL,
   polling states, cursor, token echo and retry predicates. Accept inbound
   `msg_type`/`message_type` spelling; filter bot echoes and non-text items.
   Save confirmed credentials and batch snapshots through `StateStore`.
2. Implement `qqbot::build` and `Qqbot: Channel` with shared token refresh,
   gateway loop, ACK timeout, sequence tracking, reconnect/resume, mention
   stripping and REST sends per IM_PROTOCOLS §2. Verify Resume payload against
   the official gateway reference before coding it. Use an adapter-local
   constructor accepting token/API URLs for mock tests; production `build`
   supplies official URLs. Keep endpoint overrides out of TOML.
3. Complete `run`: tracing, validation, shared store, pool, enabled adapters,
   bounded mpsc, `Router::run`, signal/task failure handling, cancellation
   and joined shutdown. Complete `weixin-login`. Document build, example TOML,
   workspace setup, permissions, login, commands, state, offline tests and
   optional Pi smoke check in `README.md`.

**Acceptance:** `cargo check --locked` (zero warnings), `cargo test --locked`
including `cargo test --locked --test weixin --test qqbot --test daemon`.

- Mock QR wait/scan/confirm/expire, credential file mode, headers, cursor
  restart and timeout, token echo, both stale error forms, one tokenless retry
  even on repeated rejection, and bounded rate-limit handling.
- Mock string/integer expiry, refresh, discovery, Identify, heartbeat/ACK,
  lost ACK, Resume and invalid session. Assert DM and group targets, trimmed
  prompts, authorization, original `msg_id` and incrementing `msg_seq`.
- Run the binary with mock iLink and the mock child through inbound → ACP →
  outbound. Send SIGTERM and SIGINT in separate runs; verify prompt cancellation,
  child cleanup and clean exit. README example deserializes with `Config`.
