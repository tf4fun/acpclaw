//! QQ Bot (official API v2) channel.
//!
//! Wire formats follow `docs/IM_PROTOCOLS.md` §2: a shared access-token
//! cache against `POST /app/getAppAccessToken`, a WebSocket gateway loop
//! (Hello → Identify/Resume → Heartbeat/ACK → Dispatch/Reconnect/Invalid
//! Session) with exponential reconnect backoff, and REST replies to
//! `/v2/users/{openid}/messages` (DM) or `/v2/groups/{group_openid}/messages`
//! (group) carrying the original `msg_id` and an incrementing `msg_seq`.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_tungstenite::tungstenite::Message;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::StreamExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Channel, value_to_string};
use crate::config::{QqbotConfig, QqbotMarkdownMode};
use crate::media::{self, MediaKind};
use crate::types::InboundAttachment;
use crate::types::{ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext};

pub const TOKEN_URL: &str = "https://bots.qq.com/app/getAppAccessToken";
pub const API_BASE_URL: &str = "https://api.sgroup.qq.com";

const MAX_CHARS: usize = 4000;
/// `GROUP_AND_C2C_EVENT` intent bit: covers C2C DMs and group @mentions.
const INTENTS: i64 = 1 << 25;
/// Refresh the access token proactively once fewer than this many seconds
/// of validity remain.
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(120);
const RECONNECT_INITIAL: Duration = Duration::from_secs(1);
const RECONNECT_MAX: Duration = Duration::from_secs(60);
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(45_000);

/// `expires_in` may be a JSON string or a JSON integer.
fn parse_expires_in(value: Option<&Value>) -> u64 {
    match value {
        Some(Value::String(text)) => text.trim().parse::<u64>().unwrap_or(0),
        Some(Value::Number(number)) => number.as_u64().unwrap_or(0),
        _ => 0,
    }
}

fn parse_token_response(body: &Value) -> Result<(String, u64)> {
    let token = body
        .get("access_token")
        .and_then(value_to_string)
        .filter(|token| !token.is_empty())
        .context("qqbot token response did not contain access_token")?;
    Ok((token, parse_expires_in(body.get("expires_in"))))
}

/// Trim a group message's leading whitespace and bot @mention. Only the
/// first mention token is stripped; later mentions stay untouched.
fn strip_group_mention(content: &str) -> &str {
    let trimmed = content.trim_start();
    if let Some((_, rest)) = trimmed.strip_prefix("<@").and_then(|s| s.split_once('>')) {
        return rest.trim_start();
    }
    let Some(rest) = trimmed.strip_prefix('@') else {
        return trimmed;
    };
    match rest.find(char::is_whitespace) {
        Some(index) => rest[index..].trim_start(),
        None => "",
    }
}

fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Access token manager
// ---------------------------------------------------------------------------

struct CachedToken {
    token: String,
    expires_at: Instant,
}

struct TokenManager {
    client: reqwest::Client,
    token_url: String,
    app_id: String,
    client_secret: String,
    cached: tokio::sync::Mutex<Option<CachedToken>>,
}

impl TokenManager {
    fn new(
        client: reqwest::Client,
        token_url: &str,
        app_id: String,
        client_secret: String,
    ) -> Self {
        Self {
            client,
            token_url: token_url.to_string(),
            app_id,
            client_secret,
            cached: tokio::sync::Mutex::new(None),
        }
    }

    fn fresh(cached: &Option<CachedToken>) -> Option<String> {
        let cached = cached.as_ref()?;
        let remaining = cached.expires_at.saturating_duration_since(Instant::now());
        if remaining >= TOKEN_REFRESH_MARGIN {
            Some(cached.token.clone())
        } else {
            None
        }
    }

    async fn invalidate(&self, rejected: &str) {
        let mut cached = self.cached.lock().await;
        if cached.as_ref().is_some_and(|entry| entry.token == rejected) {
            *cached = None;
        }
    }

    async fn access_token(&self) -> Result<String> {
        let mut lock = self.cached.lock().await;
        if let Some(token) = Self::fresh(&lock) {
            return Ok(token);
        }
        let body = json!({ "appId": self.app_id, "clientSecret": self.client_secret });
        let response = self
            .client
            .post(&self.token_url)
            .timeout(Duration::from_secs(15))
            .json(&body)
            .send()
            .await
            .context("qqbot token request failed")?;
        let status = response.status();
        let text = response
            .text()
            .await
            .context("qqbot token response could not be read")?;
        let parsed: Value = serde_json::from_str(&text).with_context(|| {
            // Never include secret material here; the response body of a
            // token endpoint is not logged either.
            format!("qqbot token request failed with HTTP {status} and a non-JSON body")
        })?;
        if !status.is_success() {
            bail!("qqbot token request failed with HTTP {status}");
        }
        let (token, expires_in) = parse_token_response(&parsed)?;
        let ttl = Duration::from_secs(expires_in);
        *lock = Some(CachedToken {
            expires_at: Instant::now()
                .checked_add(ttl)
                .context("invalid qqbot token expiry")?,
            token: token.clone(),
        });
        Ok(token)
    }
}

// ---------------------------------------------------------------------------
// Channel
// ---------------------------------------------------------------------------

#[derive(Default)]
struct GatewaySession {
    session_id: Option<String>,
    last_seq: Option<i64>,
}

struct QqbotChannel {
    allow_from: Option<Vec<String>>,
    quotes: super::quotes::Quotes,
    suspended: std::sync::atomic::AtomicBool,
    reconnecting: std::sync::atomic::AtomicBool,
    markdown_mode: QqbotMarkdownMode,
    client: reqwest::Client,
    token_manager: Arc<TokenManager>,
    api_base: String,
}

enum ConnectionOutcome {
    Shutdown,
    Reconnect,
    NonRetryable(u16),
}

impl GatewaySession {
    fn on_close(&mut self, code: u16) -> ConnectionOutcome {
        match code {
            4006 | 4007 | 4900..=4913 => {
                tracing::warn!(code, "qqbot session invalid, reconnecting with Identify");
                *self = Self::default();
                ConnectionOutcome::Reconnect
            }
            4001 | 4002 | 4010..=4014 | 4914 | 4915 => ConnectionOutcome::NonRetryable(code),
            // 4008 and 4009 permit Resume. Preserve the existing behavior
            // for other disconnects unless QQ explicitly forbids Resume.
            _ => ConnectionOutcome::Reconnect,
        }
    }
}

impl QqbotChannel {
    fn auth_header(token: &str) -> Result<reqwest::header::HeaderValue> {
        let mut header = reqwest::header::HeaderValue::from_str(&format!("QQBot {token}"))
            .context("invalid qqbot access token")?;
        header.set_sensitive(true);
        Ok(header)
    }

    async fn discover_gateway(&self, token: &str) -> Result<String> {
        let url = format!("{}/gateway", self.api_base);
        let response = self
            .client
            .get(&url)
            .header(reqwest::header::AUTHORIZATION, Self::auth_header(token)?)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .context("qqbot gateway discovery request failed")?;
        let status = response.status();
        if status.as_u16() == 401 {
            self.token_manager.invalidate(token).await;
        }
        let body: Value = response
            .json()
            .await
            .with_context(|| format!("qqbot gateway discovery failed with HTTP {status}"))?;
        if !status.is_success() {
            bail!("qqbot gateway discovery failed with HTTP {status}");
        }
        body.get("url")
            .and_then(value_to_string)
            .filter(|url| !url.trim().is_empty())
            .context("qqbot gateway discovery response did not contain a url")
    }

    async fn run_connection(
        &self,
        inbound: &mpsc::Sender<InboundMessage>,
        shutdown: &CancellationToken,
        session: &mut GatewaySession,
        backoff: &mut Duration,
    ) -> ConnectionOutcome {
        // Token (interruptible).
        let token_future = self.token_manager.access_token();
        let token = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return ConnectionOutcome::Shutdown,
            result = token_future => match result {
                Ok(token) => token,
                Err(error) => {
                    tracing::warn!(error = %error, "qqbot access token fetch failed; will retry");
                    return ConnectionOutcome::Reconnect;
                }
            },
        };

        // Gateway discovery (interruptible).
        let gateway_future = self.discover_gateway(&token);
        let gateway_url = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return ConnectionOutcome::Shutdown,
            result = gateway_future => match result {
                Ok(url) => url,
                Err(error) => {
                    tracing::warn!(error = %error, "qqbot gateway discovery failed; will retry");
                    return ConnectionOutcome::Reconnect;
                }
            },
        };

        // WebSocket connect (interruptible).
        let connect_future = tokio::time::timeout(
            Duration::from_secs(15),
            async_tungstenite::tokio::connect_async(gateway_url.as_str()),
        );
        let websocket = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return ConnectionOutcome::Shutdown,
            result = connect_future => match result {
                Ok(Ok((websocket, _response))) => websocket,
                Err(_) => return ConnectionOutcome::Reconnect,
                Ok(Err(error)) => {
                    tracing::warn!(error = %error, "qqbot gateway websocket connect failed; will retry");
                    return ConnectionOutcome::Reconnect;
                }
            },
        };
        let (mut write, mut read) = websocket.split();

        let mut heartbeat_interval: Option<tokio::time::Interval> = None;
        let mut heartbeat_span = DEFAULT_HEARTBEAT_INTERVAL;
        let mut pending_ack = false;
        let mut last_heartbeat_sent = Instant::now();
        let hello_deadline = Instant::now() + Duration::from_secs(15);

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    let _ = write
                        .send(Message::Close(Some(async_tungstenite::tungstenite::protocol::CloseFrame {
                            code: async_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
                            reason: "shutdown".into(),
                        })))
                        .await;
                    return ConnectionOutcome::Shutdown;
                }
                _ = tokio::time::sleep_until(hello_deadline), if heartbeat_interval.is_none() => {
                    tracing::warn!("qqbot gateway Hello timed out");
                    return ConnectionOutcome::Reconnect;
                }
                _ = async {
                    match heartbeat_interval.as_mut() {
                        Some(interval) => interval.tick().await,
                        None => futures::future::pending::<Instant>().await,
                    }
                } => {
                    if pending_ack {
                        if last_heartbeat_sent.elapsed() >= heartbeat_span.saturating_mul(2) {
                            tracing::warn!("qqbot gateway heartbeat ACK timed out; reconnecting");
                            return ConnectionOutcome::Reconnect;
                        }
                        continue;
                    }
                    let frame = json!({
                        "op": 1,
                        "d": session.last_seq.map_or(Value::Null, Value::from),
                    });
                    if write.send(Message::Text(frame.to_string().into())).await.is_err() {
                        tracing::warn!("qqbot gateway heartbeat send failed; reconnecting");
                        return ConnectionOutcome::Reconnect;
                    }
                    pending_ack = true;
                    last_heartbeat_sent = Instant::now();
                }
                next = read.next() => {
                    match next {
                        Some(Ok(Message::Text(text))) => {
                            let outcome = self.handle_gateway_text(
                                &text,
                                &token,
                                &mut write,
                                inbound,
                                shutdown,
                                session,
                                backoff,
                                &mut heartbeat_interval,
                                &mut heartbeat_span,
                                &mut pending_ack,
                            ).await;
                            match outcome {
                                GatewayOutcome::Stay => {}
                                GatewayOutcome::Shutdown => return ConnectionOutcome::Shutdown,
                                GatewayOutcome::Reconnect => return ConnectionOutcome::Reconnect,
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if write.send(Message::Pong(payload)).await.is_err() {
                                return ConnectionOutcome::Reconnect;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(Some(frame)))) => {
                            return session.on_close(frame.code.into());
                        }
                        Some(Ok(Message::Close(None))) | None => {
                            return ConnectionOutcome::Reconnect;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(error)) => {
                            tracing::warn!(error = %error, "qqbot gateway websocket read failed; reconnecting");
                            return ConnectionOutcome::Reconnect;
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_gateway_text<S>(
        &self,
        text: &str,
        token: &str,
        write: &mut async_tungstenite::WebSocketSender<S>,
        inbound: &mpsc::Sender<InboundMessage>,
        shutdown: &CancellationToken,
        session: &mut GatewaySession,
        backoff: &mut Duration,
        heartbeat_interval: &mut Option<tokio::time::Interval>,
        heartbeat_span: &mut Duration,
        pending_ack: &mut bool,
    ) -> GatewayOutcome
    where
        S: futures::AsyncRead + futures::AsyncWrite + Unpin,
    {
        let value: Value = match serde_json::from_str(text) {
            Ok(value) => value,
            Err(error) => {
                tracing::debug!(error = %error, "ignoring malformed qqbot gateway frame");
                return GatewayOutcome::Stay;
            }
        };
        let op = value.get("op").and_then(Value::as_i64);
        match op {
            Some(10) => {
                let interval_ms = value
                    .get("d")
                    .and_then(|d| d.get("heartbeat_interval"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                *heartbeat_span = if interval_ms > 0 {
                    Duration::from_millis(interval_ms)
                } else {
                    DEFAULT_HEARTBEAT_INTERVAL
                };
                *heartbeat_interval = Some(tokio::time::interval_at(
                    Instant::now() + *heartbeat_span,
                    *heartbeat_span,
                ));
                *pending_ack = false;

                let frame = if let (Some(session_id), Some(seq)) =
                    (session.session_id.as_ref(), session.last_seq)
                {
                    json!({
                        "op": 6,
                        "d": {
                            "token": format!("QQBot {token}"),
                            "session_id": session_id,
                            "seq": seq,
                        },
                    })
                } else {
                    // No resumable session: identify afresh.
                    session.session_id = None;
                    session.last_seq = None;
                    json!({
                        "op": 2,
                        "d": {
                            "token": format!("QQBot {token}"),
                            "intents": INTENTS,
                            "shard": [0, 1],
                            "properties": {
                                "$os": "linux",
                                "$browser": "acpclaw",
                                "$device": "acpclaw",
                            },
                        },
                    })
                };
                if write
                    .send(Message::Text(frame.to_string().into()))
                    .await
                    .is_err()
                {
                    return GatewayOutcome::Reconnect;
                }
                GatewayOutcome::Stay
            }
            Some(0) => {
                if let Some(seq) = value.get("s").and_then(Value::as_i64) {
                    session.last_seq = Some(seq);
                }
                let event = value["t"].as_str().unwrap_or_default();
                let data = &value["d"];
                let chat_type = match event {
                    "READY" | "RESUMED" => {
                        if event == "READY"
                            && let Some(id) = value_to_string(&data["session_id"])
                        {
                            session.session_id = Some(id);
                        }
                        self.reconnecting
                            .store(false, std::sync::atomic::Ordering::Relaxed);
                        *backoff = RECONNECT_INITIAL;
                        return GatewayOutcome::Stay;
                    }
                    "C2C_MESSAGE_CREATE" => ChatType::Dm,
                    "GROUP_AT_MESSAGE_CREATE" => ChatType::Group,
                    _ => return GatewayOutcome::Stay,
                };
                match build_message(chat_type, data) {
                    Some(message) => self.handoff(inbound, shutdown, message, data).await,
                    None => GatewayOutcome::Stay,
                }
            }
            Some(1) => {
                // Server-initiated heartbeat request: answer immediately.
                let frame = json!({
                    "op": 1,
                    "d": session.last_seq.map_or(Value::Null, Value::from),
                });
                if write
                    .send(Message::Text(frame.to_string().into()))
                    .await
                    .is_err()
                {
                    GatewayOutcome::Reconnect
                } else {
                    GatewayOutcome::Stay
                }
            }
            Some(7) => GatewayOutcome::Reconnect,
            Some(9) => {
                // Invalid session: the next connection must Identify.
                session.session_id = None;
                session.last_seq = None;
                GatewayOutcome::Reconnect
            }
            Some(11) => {
                *pending_ack = false;
                GatewayOutcome::Stay
            }
            _ => GatewayOutcome::Stay,
        }
    }

    async fn handoff(
        &self,
        inbound: &mpsc::Sender<InboundMessage>,
        shutdown: &CancellationToken,
        mut message: InboundMessage,
        data: &Value,
    ) -> GatewayOutcome {
        if !crate::config::admits(self.allow_from.as_deref(), &message.peer_id) {
            return GatewayOutcome::Stay;
        }
        for item in data["attachments"].as_array().into_iter().flatten() {
            let raw = item["url"].as_str().unwrap_or_default();
            let url = if raw.starts_with("//") {
                format!("https:{raw}")
            } else {
                raw.into()
            };
            let Ok(url) = reqwest::Url::parse(&url) else {
                message
                    .attachments
                    .push(InboundAttachment::unavailable(&self.client));
                continue;
            };
            message.attachments.push(InboundAttachment {
                filename: item["filename"].as_str().unwrap_or("attachment").into(),
                content_type: item["content_type"].as_str().map(str::to_owned),
                client: self.client.clone(),
                url,
                aes_key: None,
            });
        }
        message.quote = quotation(data, &message.chat, &self.quotes);
        if let Some(id) = scene_index(data, "msg_idx=")
            && let Some(summary) = element_summary(data, &message.text)
        {
            self.quotes.remember(&message.chat, id, summary);
        }
        if message.text.trim().is_empty()
            && message.attachments.is_empty()
            && message.quote.is_none()
        {
            return GatewayOutcome::Stay;
        }
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => GatewayOutcome::Shutdown,
            sent = inbound.send(message) => {
                if sent.is_err() {
                    GatewayOutcome::Shutdown
                } else {
                    GatewayOutcome::Stay
                }
            }
        }
    }

    async fn send_inner(
        &self,
        chat: &ChatKey,
        context: &ReplyContext,
        mut body: Value,
        summary: String,
    ) -> Result<()> {
        match context {
            ReplyContext::Proactive => {}
            ReplyContext::Qqbot { msg_id, msg_seq } => {
                body["msg_id"] = json!(msg_id);
                body["msg_seq"] = json!(msg_seq);
            }
            ReplyContext::Weixin { .. } => {
                bail!("qqbot send: outbound message carries a weixin reply context")
            }
        };
        let response = self.post(chat, "messages", body).await?;
        if let Some(index) = response["ext_info"]["ref_idx"].as_str() {
            self.quotes.remember(chat, index, summary);
        }
        Ok(())
    }

    async fn post(&self, chat: &ChatKey, endpoint: &str, body: Value) -> Result<Value> {
        let segment = percent_encode_segment(&chat.chat_id);
        let path = match chat.chat_type {
            ChatType::Dm => format!("v2/users/{segment}/{endpoint}"),
            ChatType::Group => format!("v2/groups/{segment}/{endpoint}"),
        };
        let url = format!("{}/{}", self.api_base, path);

        let mut force_refresh = false;
        loop {
            let token = self.token_manager.access_token().await?;
            let response = self
                .client
                .post(&url)
                .header(reqwest::header::AUTHORIZATION, Self::auth_header(&token)?)
                .timeout(Duration::from_secs(15))
                .json(&body)
                .send()
                .await
                .context("qqbot REST send request failed")?;
            let status = response.status();
            if status.as_u16() == 401 && !force_refresh {
                // Cached token may have been revoked early: refresh once.
                self.token_manager.invalidate(&token).await;
                force_refresh = true;
                continue;
            }
            let text = response
                .text()
                .await
                .context("qqbot REST send response could not be read")?;
            let parsed: Option<Value> = serde_json::from_str(&text).ok();
            let code = parsed
                .as_ref()
                .and_then(|v| v.get("code"))
                .and_then(Value::as_i64)
                .filter(|c| *c != 0);
            if !status.is_success() || code.is_some() {
                let message = match code {
                    Some(code) => format!("qqbot REST send failed with code {code}"),
                    None => format!("qqbot REST send failed with HTTP {status}"),
                };
                if status.is_success() || matches!(status.as_u16(), 400 | 403 | 415 | 422) {
                    return Err(Rejected(message).into());
                }
                bail!(message);
            }
            return Ok(parsed.unwrap_or(Value::Null));
        }
    }
}

/// A definite server rejection can be retried as plain text. A disconnected
/// or timed-out request may already have delivered the original Markdown.
#[derive(Debug)]
struct Rejected(String);
impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Rejected {}

enum GatewayOutcome {
    Stay,
    Shutdown,
    Reconnect,
}

fn scene_index<'a>(data: &'a Value, prefix: &str) -> Option<&'a str> {
    data["message_scene"]["ext"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .find_map(|entry| entry.strip_prefix(prefix).filter(|v| !v.is_empty()))
}

fn element_summary(element: &Value, text: &str) -> Option<String> {
    if !text.trim().is_empty() {
        return Some(super::quotes::summary("", text));
    }
    let attachment = element["attachments"].as_array()?.first()?;
    let mime = attachment["content_type"].as_str().unwrap_or_default();
    let kind = match mime.split('/').next() {
        Some("image") => "图片",
        Some("video") => "视频",
        Some("audio" | "voice") => "语音",
        _ => "文件",
    };
    Some(super::quotes::summary(
        kind,
        attachment["filename"].as_str().unwrap_or("attachment"),
    ))
}

fn quotation(data: &Value, chat: &ChatKey, cache: &super::quotes::Quotes) -> Option<String> {
    let id = scene_index(data, "ref_msg_idx=");
    if data["message_type"].as_i64() != Some(103) && id.is_none() {
        return None;
    }
    let quoted = data["msg_elements"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|v| id.is_none() || v["msg_idx"].as_str().is_none_or(|idx| Some(idx) == id))
        .find_map(|v| element_summary(v, v["content"].as_str().unwrap_or_default()));
    Some(
        quoted
            .or_else(|| id.and_then(|key| cache.get(chat, key)))
            .unwrap_or_else(|| super::quotes::MISS.into()),
    )
}

fn build_message(chat_type: ChatType, data: &Value) -> Option<InboundMessage> {
    let msg_id = value_to_string(&data["id"])?;
    let author = &data["author"];
    let content = value_to_string(&data["content"]).unwrap_or_default();
    let (chat_id, peer_id, text) = match chat_type {
        ChatType::Dm => {
            let peer = value_to_string(&author["user_openid"])?;
            (peer.clone(), peer, content)
        }
        ChatType::Group => (
            value_to_string(&data["group_openid"])?,
            value_to_string(&author["member_openid"])?,
            strip_group_mention(&content).to_owned(),
        ),
    };
    Some(InboundMessage {
        quote: None,
        attachments: vec![],
        chat: ChatKey {
            channel: ChannelKind::Qqbot,
            chat_type,
            chat_id,
        },
        peer_id,
        msg_id: msg_id.clone(),
        text,
        reply_context: Some(ReplyContext::Qqbot { msg_id, msg_seq: 1 }),
    })
}

impl Channel for QqbotChannel {
    fn status(&self) -> &'static str {
        if self.suspended.load(std::sync::atomic::Ordering::Relaxed) {
            "suspended (gateway)"
        } else if self.reconnecting.load(std::sync::atomic::Ordering::Relaxed) {
            "reconnecting (gateway)"
        } else {
            "running"
        }
    }
    fn typing_uses_reply(&self, chat: &ChatKey) -> bool {
        chat.chat_type == ChatType::Dm
    }

    fn send_typing<'a>(
        &'a self,
        chat: &'a ChatKey,
        context: Option<&'a ReplyContext>,
        active: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let Some(ReplyContext::Qqbot { msg_id, msg_seq }) = context else {
                return;
            };
            if active && chat.chat_type == ChatType::Dm && !msg_id.trim().is_empty() {
                let body = json!({"msg_type":6,"msg_id":msg_id,"msg_seq":msg_seq,"input_notify":{"input_type":1,"input_second":60}});
                if let Err(error) = self.post(chat, "messages", body).await {
                    tracing::debug!(%error,"qqbot typing failed");
                }
            }
        })
    }
    fn kind(&self) -> ChannelKind {
        ChannelKind::Qqbot
    }

    fn max_chars(&self) -> NonZeroUsize {
        NonZeroUsize::new(MAX_CHARS).expect("nonzero constant")
    }

    fn run(
        &self,
        inbound: mpsc::Sender<InboundMessage>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut session = GatewaySession::default();
            let mut backoff = RECONNECT_INITIAL;
            loop {
                if shutdown.is_cancelled() {
                    return Ok(());
                }
                let connection =
                    self.run_connection(&inbound, &shutdown, &mut session, &mut backoff);
                match tokio::select! {
                    biased;
                    outcome = connection => outcome,
                    _ = shutdown.cancelled() => return Ok(()),
                } {
                    ConnectionOutcome::Shutdown => return Ok(()),
                    ConnectionOutcome::NonRetryable(code) => {
                        self.suspended
                            .store(true, std::sync::atomic::Ordering::Relaxed);
                        tracing::error!(
                            code,
                            "qqbot gateway forbids both Resume and Identify. Gateway suspended until daemon restart"
                        );
                        // Returning early would shut down the other channels too.
                        shutdown.cancelled().await;
                        return Ok(());
                    }
                    ConnectionOutcome::Reconnect => {
                        self.reconnecting
                            .store(true, std::sync::atomic::Ordering::Relaxed);
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        backoff = std::cmp::min(backoff.saturating_mul(2), RECONNECT_MAX);
                    }
                }
            }
        })
    }

    fn strip_markdown(&self) -> bool {
        self.markdown_mode == QqbotMarkdownMode::Strip
    }

    fn format_text<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        if self.strip_markdown() {
            crate::format::markdown_to_qq_plain(text).into()
        } else {
            text.into()
        }
    }

    fn send_chunk(&self, mut message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.markdown_mode == QqbotMarkdownMode::Native {
                let body = json!({"msg_type":2,"markdown":{"content":message.text}});
                match self
                    .send_inner(
                        &message.chat,
                        &message.reply_context,
                        body,
                        super::quotes::summary("", &message.text),
                    )
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(error) if !error.is::<Rejected>() => return Err(error),
                    Err(error) => {
                        tracing::warn!(%error, "QQ Markdown rejected, retrying as plain text")
                    }
                }
                message.text = crate::format::markdown_to_qq_plain(&message.text);
            }
            self.send_inner(
                &message.chat,
                &message.reply_context,
                json!({"content":message.text,"msg_type":0}),
                super::quotes::summary("", &message.text),
            )
            .await
        })
    }

    fn send_media(
        &self,
        chat: ChatKey,
        context: ReplyContext,
        path: crate::media::MediaPath,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let upload = media::read(&path).await?;
            let file_type = match upload.kind {
                MediaKind::Image => 1,
                MediaKind::Video => 2,
                MediaKind::Voice => 3,
                MediaKind::File => 4,
            };
            let mut body = json!({"file_type":file_type,"srv_send_msg":false,"file_data":STANDARD.encode(upload.bytes)});
            if file_type == 4 {
                body["file_name"] = json!(upload.name);
            }
            let result = self.post(&chat, "files", body).await?;
            let info = result["file_info"]
                .as_str()
                .or_else(|| result["data"]["file_info"].as_str())
                .filter(|s| !s.is_empty())
                .context("qqbot upload missing file_info")?;
            self.send_inner(
                &chat,
                &context,
                json!({"msg_type":7,"media":{"file_info":info}}),
                super::quotes::summary(
                    match file_type {
                        1 => "图片",
                        2 => "视频",
                        3 => "语音",
                        _ => "文件",
                    },
                    &upload.name,
                ),
            )
            .await
        })
    }
}

/// Build the QQ Bot channel against the official endpoints.
pub fn build(config: QqbotConfig) -> Result<Arc<dyn Channel>> {
    build_with_endpoints(config, TOKEN_URL, API_BASE_URL)
}

/// Build the QQ Bot channel against explicit token/API base URLs.
/// Production code uses [`build`]; tests point these at a local mock.
pub fn build_with_endpoints(
    config: QqbotConfig,
    token_url: &str,
    api_base_url: &str,
) -> Result<Arc<dyn Channel>> {
    let app_id = config.resolved_app_id()?.ok_or_else(|| {
        anyhow::anyhow!(
            "channels.qqbot.app_id: required when the qqbot channel is enabled (set app_id or app_id_env)"
        )
    })?;
    let client_secret = config.resolved_client_secret()?.ok_or_else(|| {
        anyhow::anyhow!(
            "channels.qqbot.client_secret: required when the qqbot channel is enabled (set client_secret or client_secret_env)"
        )
    })?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .context("qqbot channel: cannot build HTTP client")?;
    let token_manager = Arc::new(TokenManager::new(
        client.clone(),
        token_url,
        app_id,
        client_secret,
    ));
    Ok(Arc::new(QqbotChannel {
        allow_from: config.allow_from,
        quotes: Default::default(),
        suspended: Default::default(),
        reconnecting: Default::default(),
        markdown_mode: config.markdown_mode,
        client,
        token_manager,
        api_base: api_base_url.trim_end_matches('/').to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_qq_quotes_stay_with_the_original_chat_and_body() {
        let mut cases = crate::test_inputs::Cases(0x5520_13cf);
        let cache = super::super::quotes::Quotes::default();
        let chat = ChatKey {
            channel: ChannelKind::Qqbot,
            chat_type: ChatType::Dm,
            chat_id: "me".into(),
        };
        let group = ChatKey {
            chat_type: ChatType::Group,
            ..chat.clone()
        };
        for _ in 0..600 {
            let id = cases.next().to_string();
            let value = cases.text(&[
                "\n/deny ABC",
                "msg_idx=",
                "ref_msg_idx=",
                "/stop",
                "file.pdf",
                "MEDIA:",
            ]);
            let quoted = super::super::quotes::summary("", &value);
            cache.remember(&chat, &id, quoted.clone());
            let mut msg = json!({"id":"body","author":{"user_openid":"me"},"content":"/stop","message_type":103,
                "message_scene":{"ext":[format!("msg_idx={value}"), format!("ref_msg_idx={id}")]}});
            assert_eq!(quotation(&msg, &chat, &cache), Some(quoted));
            assert_eq!(
                quotation(&msg, &group, &cache).unwrap(),
                super::super::quotes::MISS
            );
            msg["msg_elements"] = json!([{"msg_idx":id,"content":format!("title {value}")}]);
            let quote = quotation(&msg, &chat, &cache).unwrap();
            assert!(quote.starts_with("[引用: title") && quote.chars().count() <= 500);
            assert!(!quote.chars().any(char::is_control));
            assert_eq!(build_message(ChatType::Dm, &msg).unwrap().text, "/stop");
        }
    }

    #[test]
    fn expires_in_parses_string_and_integer() {
        assert_eq!(parse_expires_in(Some(&json!("7200"))), 7200);
        assert_eq!(parse_expires_in(Some(&json!(7200))), 7200);
        assert_eq!(parse_expires_in(Some(&json!(" 60 "))), 60);
        assert_eq!(parse_expires_in(Some(&json!(1.5))), 0);
        assert_eq!(parse_expires_in(None), 0);
    }

    #[test]
    fn token_response_parsing() {
        let (token, ttl) =
            parse_token_response(&json!({"access_token": "t", "expires_in": "7200"})).unwrap();
        assert_eq!(token, "t");
        assert_eq!(ttl, 7200);
        let (token, ttl) =
            parse_token_response(&json!({"access_token": "t2", "expires_in": 60})).unwrap();
        assert_eq!(token, "t2");
        assert_eq!(ttl, 60);
        assert!(parse_token_response(&json!({"expires_in": 1})).is_err());
    }

    #[test]
    fn group_mention_stripping() {
        assert_eq!(strip_group_mention("@bot hello"), "hello");
        assert_eq!(strip_group_mention("  @bot\nhello world"), "hello world");
        assert_eq!(strip_group_mention("@bot"), "");
        assert_eq!(strip_group_mention("plain text"), "plain text");
        assert_eq!(strip_group_mention("  leading"), "leading");
        assert_eq!(strip_group_mention("@bot hi @someone"), "hi @someone");
        assert_eq!(strip_group_mention("mail a@b.com"), "mail a@b.com");
    }

    #[test]
    fn percent_encoding_keeps_unreserved_characters() {
        assert_eq!(percent_encode_segment("abc-._~123"), "abc-._~123");
        assert_eq!(percent_encode_segment("a b/c?d"), "a%20b%2Fc%3Fd");
    }
}
