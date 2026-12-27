//! Weixin (Tencent iLink Bot) channel.
//!
//! Wire formats follow `docs/IM_PROTOCOLS.md` §1: QR login via
//! `get_bot_qrcode` / `get_qrcode_status`, long-poll inbound via
//! `POST /ilink/bot/getupdates`, and outbound text replies via
//! `POST /ilink/bot/sendmessage` echoing the latest per-peer
//! `context_token`, with a single tokenless retry on stale-session
//! errors and bounded backoff retries on real rate limits.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use agent_client_protocol::schema::v1::{ToolCallId, ToolCallStatus, ToolKind};
use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use futures::future::BoxFuture;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use super::{Channel, value_to_string};
use crate::config::{WeixinConfig, WeixinMarkdownMode};
use crate::media::{self, MediaKind};
use crate::state::{StateStore, WeixinCredentials, WeixinSync};
use crate::types::InboundAttachment;
use crate::types::{ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext};

pub const CHANNEL_VERSION: &str = "2.2.0";

const ILINK_APP_ID: &str = "bot";
const ILINK_APP_CLIENT_VERSION: &str = "131584";
const MAX_CHARS: usize = 2000;
/// Real rate-limit (`-2` with an unrelated message) retries.
const RATE_LIMIT_MAX_RETRIES: usize = 3;
const RATE_LIMIT_BASE_DELAY: Duration = Duration::from_millis(200);
/// Per-request timeout for the long-poll. The server holds the request for
/// roughly 35s; a timeout is a normal empty poll, not an error.
const POLL_TIMEOUT: Duration = Duration::from_secs(40);
const POLL_ERROR_BACKOFF: Duration = Duration::from_secs(1);
const LOGIN_POLL_INTERVAL: Duration = Duration::from_millis(250);
const LOGIN_MAX_CONSECUTIVE_ERRORS: usize = 5;
const LOGIN_DEADLINE: Duration = Duration::from_secs(15 * 60);

fn normalize_base_url(base_url: &str) -> String {
    base_url.trim_end_matches('/').to_string()
}

/// `X-WECHAT-UIN`: base64 of the decimal string of a random u32.
fn wechat_uin() -> String {
    let uuid = uuid::Uuid::new_v4();
    let bytes = uuid.as_bytes();
    let value = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    BASE64_STANDARD.encode(value.to_string())
}

fn build_headers(token: Option<&str>, json_content: bool) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if json_content {
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/json"),
        );
    }
    headers.insert(
        "ilink-app-id",
        reqwest::header::HeaderValue::from_static(ILINK_APP_ID),
    );
    headers.insert(
        "ilink-app-clientversion",
        reqwest::header::HeaderValue::from_static(ILINK_APP_CLIENT_VERSION),
    );
    if json_content {
        headers.insert(
            "authorizationtype",
            reqwest::header::HeaderValue::from_static("ilink_bot_token"),
        );
        headers.insert(
            "x-wechat-uin",
            wechat_uin().parse().expect("base64 is ASCII"),
        );
    }
    if let Some(token) = token {
        let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
            .expect("validated weixin token");
        value.set_sensitive(true);
        headers.insert(reqwest::header::AUTHORIZATION, value);
    }
    headers
}

fn base_info() -> Value {
    json!({ "channel_version": CHANNEL_VERSION })
}

/// A wrapper error in `ret` can accompany a more specific `errcode`.
fn code_and_message(body: &Value) -> (Option<i64>, String) {
    let ret = body.get("ret").and_then(Value::as_i64);
    let errcode = body.get("errcode").and_then(Value::as_i64);
    let code = match (ret, errcode) {
        (Some(-14), _) | (_, Some(-14)) => Some(-14),
        (Some(-2), _) | (_, Some(-2)) => Some(-2),
        (Some(0), Some(other)) => Some(other),
        (Some(code), _) => Some(code),
        (None, other) => other,
    };
    let message = ["errmsg", "msg", "message"]
        .into_iter()
        .filter_map(|key| body.get(key)?.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    (code, message)
}

fn send_accepted(body: &Value) -> bool {
    ["ret", "errcode"]
        .iter()
        .all(|k| body.get(*k).is_none_or(|v| v == 0))
}

fn is_stale_session(code: Option<i64>, message: &str) -> bool {
    match code {
        Some(-14) => true,
        Some(-2) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("prepare failed") || lower.contains("unknown error")
        }
        _ => false,
    }
}

// iLink sends uint64 values both as JSON integers and as strings. Never
// round-trip identifiers through a float.
fn message_id(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().into()),
        Value::Number(n) => n.as_u64().map(|id| id.to_string()),
        _ => None,
    }
}

fn transcript(item: &Value) -> Option<&str> {
    (item["type"].as_i64() == Some(3)).then_some(())?;
    let text = item["voice_item"]["text"].as_str()?.trim();
    (!text.is_empty()).then_some(text)
}

fn extract_text(message: &Value) -> String {
    let mut text = String::new();
    let mut voice = false;
    for item in message["item_list"].as_array().into_iter().flatten() {
        if let Some(words) = transcript(item) {
            voice = true;
            text.push_str(words);
        } else if item["type"].as_i64() == Some(1)
            && let Some(part) = value_to_string(&item["text_item"]["text"])
        {
            text.push_str(&part);
        }
    }
    // Always prefix the entire body, including mixed text/voice items, so
    // transcriptions can never complete a partially typed slash command.
    if voice {
        format!("[语音转文字] {text}")
    } else {
        text
    }
}

fn item_summary(item: &Value, filename: Option<&str>) -> Option<String> {
    use super::quotes::summary;
    if let Some(words) = transcript(item) {
        return Some(summary("", &format!("[语音转文字] {words}")));
    }
    let (kind, field, default) = match item["type"].as_i64()? {
        1 => {
            return item["text_item"]["text"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .map(|s| summary("", s));
        }
        2 => ("图片", "image_item", "image.jpg"),
        3 => ("语音", "voice_item", "voice.silk"),
        4 => ("文件", "file_item", "attachment"),
        5 => ("视频", "video_item", "video.mp4"),
        _ => return None,
    };
    let name = filename
        .or_else(|| item[field]["file_name"].as_str())
        .unwrap_or(default);
    Some(summary(kind, name))
}

fn quotation(message: &Value, chat: &ChatKey, cache: &super::quotes::Quotes) -> Option<String> {
    let reference = message["item_list"]
        .as_array()?
        .iter()
        .find_map(|item| item.get("ref_msg").filter(|v| v.is_object()))?;
    let item = &reference["message_item"];
    let id = message_id(&reference["svr_id"]).or_else(|| message_id(&item["msg_id"]));
    item_summary(item, None)
        .or_else(|| id.as_ref().and_then(|k| cache.get(chat, k)))
        .or_else(|| {
            reference["title"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .map(|s| super::quotes::summary("", s))
        })
        .or_else(|| Some(super::quotes::MISS.into()))
}

fn message_type(message: &Value) -> Option<i64> {
    message
        .get("message_type")
        .or_else(|| message.get("msg_type"))
        .and_then(Value::as_i64)
}

// ---------------------------------------------------------------------------
// QR login
// ---------------------------------------------------------------------------

/// Display only the ends of long IDs in access-policy messages.
pub fn masked_id(id: &str) -> String {
    let clean: Vec<_> = id.chars().filter(|c| !c.is_control()).collect();
    if clean.len() <= 6 {
        return "…".into();
    }
    format!(
        "{}…{}",
        clean[..3].iter().collect::<String>(),
        clean[clean.len() - 3..].iter().collect::<String>()
    )
}

/// Run the QR login flow: fetch a QR ticket, print its URL for scanning,
/// poll until confirmation (or expiry), then persist the credentials.
pub async fn login(config: &WeixinConfig, state: Arc<dyn StateStore>) -> Result<()> {
    config.validate_base_url()?;
    let base_url = normalize_base_url(&config.base_url);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("weixin login: cannot build HTTP client")?;

    let qr_request = client
        .get(format!("{base_url}/ilink/bot/get_bot_qrcode?bot_type=3"))
        .headers(build_headers(None, false))
        .timeout(POLL_TIMEOUT);
    let qr_body: Value = qr_request
        .send()
        .await
        .context("weixin login: failed to fetch QR code")?
        .error_for_status()
        .context("weixin login: QR code request failed")?
        .json()
        .await
        .context("weixin login: QR code response was not JSON")?;

    let (qr_code, _) = code_and_message(&qr_body);
    if let Some(code) = qr_code.filter(|code| *code != 0) {
        bail!("weixin login: get_bot_qrcode failed with code {code}");
    }
    let ticket = qr_body
        .get("qrcode")
        .and_then(value_to_string)
        .filter(|ticket| !ticket.trim().is_empty())
        .context("weixin login: get_bot_qrcode response did not contain a qrcode ticket")?;
    let qr_url = qr_body
        .get("qrcode_img_content")
        .and_then(value_to_string)
        .unwrap_or_default();

    if qr_url.is_empty() {
        println!("Open this QR code ticket in WeChat to log in: {ticket}");
    } else {
        println!("Scan this QR code with WeChat to log in:");
        println!("{qr_url}");
    }
    println!("Waiting for the QR code to be scanned...");

    let deadline = tokio::time::Instant::now() + LOGIN_DEADLINE;
    let mut consecutive_errors = 0usize;
    let mut announced_scanned = false;
    loop {
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "weixin login: timed out waiting for QR confirmation; run `acpclaw weixin-login` again"
            );
        }
        let status_url = {
            let mut url = reqwest::Url::parse(&format!("{base_url}/ilink/bot/get_qrcode_status"))
                .context("weixin login: invalid base URL")?;
            url.query_pairs_mut().append_pair("qrcode", &ticket);
            url
        };
        let status_request = client
            .get(status_url)
            .headers(build_headers(None, false))
            .timeout(POLL_TIMEOUT);
        let polled = match status_request
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
        {
            Ok(response) => response.json().await,
            Err(error) => Err(error),
        };
        let body: Value = match polled {
            Ok(body) => {
                consecutive_errors = 0;
                body
            }
            Err(error) if error.is_timeout() => continue,
            Err(error) => {
                consecutive_errors += 1;
                if consecutive_errors >= LOGIN_MAX_CONSECUTIVE_ERRORS {
                    bail!(
                        "weixin login: QR status polling failed repeatedly: {}",
                        error.without_url()
                    );
                }
                tokio::time::sleep(LOGIN_POLL_INTERVAL).await;
                continue;
            }
        };

        if let Some(code) = code_and_message(&body).0.filter(|code| *code != 0) {
            bail!("weixin login: QR status failed with code {code}");
        }
        match body.get("status").and_then(value_to_string).as_deref() {
            Some("confirmed") => {
                let bot_token = body
                    .get("bot_token")
                    .and_then(value_to_string)
                    .filter(|token| !token.trim().is_empty())
                    .context("weixin login: confirmation response did not contain bot_token")?;
                let account_id = body
                    .get("ilink_bot_id")
                    .and_then(value_to_string)
                    .filter(|id| !id.trim().is_empty())
                    .context("weixin login: confirmation response did not contain ilink_bot_id")?;
                let ilink_user_id = body
                    .get("ilink_user_id")
                    .and_then(value_to_string)
                    .unwrap_or_default();
                let confirmed_base_url = body
                    .get("baseurl")
                    .and_then(value_to_string)
                    .filter(|url| !url.trim().is_empty())
                    .map(|url| normalize_base_url(&url));
                if let Some(url) = &confirmed_base_url {
                    crate::config::validate_http_url(url, "weixin login: baseurl")?;
                }
                let scanner = !ilink_user_id.trim().is_empty();
                state
                    .save_credentials(WeixinCredentials {
                        bot_token,
                        account_id: account_id.clone(),
                        ilink_user_id,
                        base_url: Some(confirmed_base_url.unwrap_or(base_url)),
                    })
                    .await?;
                println!(
                    "Weixin login confirmed for account {}. Credentials saved.",
                    masked_id(&account_id)
                );
                if scanner {
                    println!(
                        "With this saved login, only the scanner has access by default on next startup. To add others, list the scanner and trusted sender IDs in channels.weixin.allow_from."
                    );
                } else {
                    println!(
                        "Scanner unknown. Set channels.weixin.allow_from or run weixin-login again before starting the daemon."
                    );
                }
                return Ok(());
            }
            Some("expired") => {
                bail!("weixin login: QR code expired; run `acpclaw weixin-login` again")
            }
            Some("scaned") => {
                if !announced_scanned {
                    announced_scanned = true;
                    println!("QR code scanned; confirm the login on your phone.");
                }
            }
            _ => {}
        }
        tokio::time::sleep(LOGIN_POLL_INTERVAL).await;
    }
}

// ---------------------------------------------------------------------------
// Channel
// ---------------------------------------------------------------------------

fn parse_aes_key(item: &Value) -> Result<Option<[u8; 16]>> {
    let encoded = if let Some(hex) = item["aeskey"].as_str().filter(|s| !s.is_empty()) {
        hex.as_bytes().to_vec()
    } else if let Some(key) = item["media"]["aes_key"].as_str().filter(|s| !s.is_empty()) {
        let raw = BASE64_STANDARD.decode(key)?;
        if raw.len() == 16 {
            return Ok(Some(raw.try_into().unwrap()));
        }
        raw
    } else {
        return Ok(None);
    };
    anyhow::ensure!(
        encoded.len() == 32 && encoded.iter().all(u8::is_ascii_hexdigit),
        "invalid iLink AES key"
    );
    let mut key = [0; 16];
    for (byte, pair) in key.iter_mut().zip(encoded.chunks_exact(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
    }
    Ok(Some(key))
}

struct WeixinChannel {
    allow_from: Option<Vec<String>>,
    quotes: super::quotes::Quotes,
    paused: AtomicBool,
    retrying: AtomicBool,
    sync_dirty: AtomicBool,
    markdown_mode: WeixinMarkdownMode,
    tool_progress: bool,
    tickets: Mutex<std::collections::VecDeque<(String, String)>>,
    client: reqwest::Client,
    base_url: String,
    cdn_base_url: String,
    token: String,
    account_id: String,
    state: Arc<dyn StateStore>,
    sync: Mutex<WeixinSync>,
}

impl WeixinChannel {
    async fn poll_backoff(&self, shutdown: &CancellationToken) {
        self.retrying.store(true, Ordering::Relaxed);
        shutdown
            .run_until_cancelled(tokio::time::sleep(POLL_ERROR_BACKOFF))
            .await;
    }

    fn cdn_url(
        &self,
        full: &Value,
        endpoint: &str,
        param: &Value,
        filekey: Option<&str>,
    ) -> Result<reqwest::Url> {
        if let Some(url) = full.as_str().filter(|s| !s.is_empty()) {
            return Ok(reqwest::Url::parse(url)?);
        }
        let mut url = reqwest::Url::parse(&format!("{}/{endpoint}", self.cdn_base_url))?;
        let param = param
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing iLink CDN parameter")?;
        url.query_pairs_mut()
            .append_pair("encrypted_query_param", param);
        if let Some(key) = filekey {
            url.query_pairs_mut().append_pair("filekey", key);
        }
        Ok(url)
    }

    fn attachment(&self, entry: &Value) -> Result<Option<InboundAttachment>> {
        if transcript(entry).is_some() {
            return Ok(None);
        }
        let (field, name, mime) = match entry["type"].as_i64() {
            Some(2) => ("image_item", "image.jpg", "image/jpeg"),
            Some(3) => ("voice_item", "voice.silk", "audio/silk"),
            Some(4) => ("file_item", "attachment", "application/octet-stream"),
            Some(5) => ("video_item", "video.mp4", "video/mp4"),
            _ => return Ok(None),
        };
        let item = &entry[field];
        let media = &item["media"];
        let url = self.cdn_url(
            &media["full_url"],
            "download",
            &media["encrypt_query_param"],
            None,
        )?;
        Ok(Some(InboundAttachment {
            client: self.client.clone(),
            url,
            filename: item["file_name"].as_str().unwrap_or(name).into(),
            content_type: Some(item["content_type"].as_str().unwrap_or(mime).into()),
            aes_key: parse_aes_key(item)?,
        }))
    }

    async fn upload(&self, peer: &str, path: &media::MediaPath) -> Result<Value> {
        let upload = media::read(path).await?;
        let media_type = match upload.kind {
            MediaKind::Image => 1,
            MediaKind::Video => 2,
            MediaKind::File | MediaKind::Voice => 3,
        };
        let rawsize = upload.bytes.len();
        let (aeskey, filekey, digest, ciphertext) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                use std::io::Read;
                let mut random = [[0u8; 16]; 2];
                std::fs::File::open("/dev/urandom")?.read_exact(random.as_flattened_mut())?;
                let [key, id] = random;
                Ok((
                    media::hex(&key),
                    media::hex(&id),
                    media::md5(&upload.bytes),
                    media::encrypt(upload.bytes, key),
                ))
            })
            .await??;
        let size = ciphertext.len();
        let result = self
            .post_json(
                "getuploadurl",
                json!({
                    "filekey":filekey,"media_type":media_type,"to_user_id":peer,
                    "rawsize":rawsize,"rawfilemd5":digest,"filesize":size,
                    "no_need_thumb":true,"aeskey":aeskey,"base_info":base_info(),
                }),
            )
            .await?;
        let url = self.cdn_url(
            &result["upload_full_url"],
            "upload",
            &result["upload_param"],
            Some(&filekey),
        )?;
        let response = self
            .client
            .post(url)
            .header("Content-Type", "application/octet-stream")
            .body(ciphertext)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?
            .error_for_status()
            .map_err(reqwest::Error::without_url)?;
        let param = response
            .headers()
            .get("x-encrypted-param")
            .context("missing x-encrypted-param")?
            .to_str()?;
        anyhow::ensure!(!param.is_empty(), "empty x-encrypted-param");
        // iLink expects base64 of the ASCII hex string, not of the raw key.
        let media = json!({"aes_key":BASE64_STANDARD.encode(aeskey),"encrypt_type":1,"encrypt_query_param":param});
        Ok(match media_type {
            1 => json!({"type":2,"image_item":{"media":media,"mid_size":size}}),
            2 => {
                json!({"type":5,"video_item":{"media":media,"video_size":size,"play_length":0,"video_md5":digest}})
            }
            _ => {
                json!({"type":4,"file_item":{"media":media,"file_name":upload.name,"len":rawsize.to_string()}})
            }
        })
    }

    async fn post_json(&self, endpoint: &str, body: Value) -> Result<Value> {
        let result: Value = self
            .client
            .post(format!("{}/ilink/bot/{endpoint}", self.base_url))
            .headers(build_headers(Some(&self.token), true))
            .json(&body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if let Some(code) = code_and_message(&result).0.filter(|n| *n != 0) {
            bail!("weixin {endpoint} failed with code {code}");
        }
        Ok(result)
    }

    async fn typing_inner(
        &self,
        peer: &str,
        context: Option<&ReplyContext>,
        active: bool,
    ) -> Result<()> {
        let cached = self
            .tickets
            .lock()
            .await
            .iter()
            .find(|(id, _)| id == peer)
            .map(|(_, ticket)| ticket.clone());
        let ticket = match cached {
            Some(ticket) => ticket,
            None if !active => return Ok(()),
            None => {
                let token = match context {
                    Some(ReplyContext::Weixin {
                        context_token: Some(token),
                        ..
                    }) => Some(token.clone()),
                    _ => self.sync.lock().await.context_tokens.get(peer).cloned(),
                };
                let response = self
                    .post_json(
                        "getconfig",
                        json!({
                            "ilink_user_id":peer, "context_token":token, "base_info":base_info()
                        }),
                    )
                    .await?;
                let ticket = response["typing_ticket"]
                    .as_str()
                    .filter(|t| !t.is_empty())
                    .context("missing typing_ticket")?
                    .to_owned();
                if peer.len() <= 1024 && ticket.len() <= 4096 {
                    let mut tickets = self.tickets.lock().await;
                    tickets.retain(|(id, _)| id != peer);
                    if tickets.len() >= 128 {
                        tickets.pop_front();
                    }
                    tickets.push_back((peer.into(), ticket.clone()));
                }
                ticket
            }
        };
        self.post_json("sendtyping",json!({
            "ilink_user_id":peer,"typing_ticket":ticket,"status":if active {1} else {2},"base_info":base_info()
        })).await?;
        Ok(())
    }

    async fn discard_stored_token(&self, peer_id: &str, rejected: &str) {
        let mut sync = self.sync.lock().await;
        if sync
            .context_tokens
            .get(peer_id)
            .is_some_and(|t| t == rejected)
        {
            sync.context_tokens.remove(peer_id);
            if let Err(error) = self
                .state
                .save_sync(self.account_id.clone(), sync.clone())
                .await
            {
                self.sync_dirty.store(true, Ordering::Relaxed);
                tracing::warn!(%error, "failed to persist weixin token cleanup");
            }
        }
    }

    async fn post_sendmessage(
        &self,
        peer_id: &str,
        item: &Value,
        context_token: Option<&str>,
        client_id: &str,
        run_id: Option<uuid::Uuid>,
    ) -> Result<Value> {
        let mut msg = json!({
            "from_user_id": "",
            "to_user_id": peer_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [item],
        });
        if let Some(token) = context_token {
            msg["context_token"] = json!(token);
        }
        if let Some(id) = run_id {
            msg["run_id"] = json!(id.to_string());
        }
        let body = json!({ "msg": msg, "base_info": base_info() });
        let response = self
            .client
            .post(format!("{}/ilink/bot/sendmessage", self.base_url))
            .headers(build_headers(Some(&self.token), true))
            .timeout(Duration::from_secs(15))
            .json(&body)
            .send()
            .await
            .context("weixin sendmessage request failed")?;
        let status = response.status();
        let text_body = response
            .text()
            .await
            .context("weixin sendmessage response could not be read")?;
        let parsed: Value = serde_json::from_str(&text_body).with_context(|| {
            if status.is_success() {
                "weixin sendmessage response was not JSON".to_string()
            } else {
                format!("weixin sendmessage failed with HTTP {status} and a non-JSON body")
            }
        })?;
        if !status.is_success() && matches!(code_and_message(&parsed).0, None | Some(0)) {
            bail!("weixin sendmessage failed with HTTP {status}");
        }
        Ok(parsed)
    }

    async fn send_inner(
        &self,
        peer_id: String,
        context: ReplyContext,
        item: Value,
        filename: Option<&str>,
    ) -> Result<()> {
        let (fallback, run_id) = match context {
            ReplyContext::Weixin {
                context_token,
                run_id,
            } => (context_token, run_id),
            _ => (None, None),
        };
        let mut context_token = self
            .sync
            .lock()
            .await
            .context_tokens
            .get(&peer_id)
            .cloned()
            .or_else(|| fallback.filter(|t| !t.trim().is_empty()));
        let client_id = uuid::Uuid::new_v4().to_string();
        let mut rate_limit_retries = 0usize;
        let mut stale_retry = false;

        loop {
            let body = self
                .post_sendmessage(
                    &peer_id,
                    &item,
                    context_token.as_deref(),
                    &client_id,
                    run_id,
                )
                .await?;
            let (code, server_message) = code_and_message(&body);
            match code {
                None | Some(0) if send_accepted(&body) => {
                    if let (Some(id), Some(summary)) = (
                        message_id(&body["message_id"]),
                        item_summary(&item, filename),
                    ) {
                        self.quotes.remember(
                            &ChatKey {
                                channel: ChannelKind::Weixin,
                                chat_type: ChatType::Dm,
                                chat_id: peer_id,
                            },
                            &id,
                            summary,
                        );
                    }
                    return Ok(());
                }
                None | Some(0) => bail!("weixin sendmessage invalid result code"),
                Some(code) if stale_retry => {
                    bail!("weixin tokenless retry failed with code {code}")
                }
                Some(_) if is_stale_session(code, &server_message) => {
                    if let Some(rejected) = context_token.take() {
                        // Stale session: retry exactly once without the
                        // context token, then surface a clear error.
                        tracing::warn!(
                            peer_id = %peer_id,
                            code = ?code,
                            "weixin sendmessage rejected stale context_token; retrying without it"
                        );
                        self.discard_stored_token(&peer_id, &rejected).await;
                        stale_retry = true;
                        continue;
                    }
                    bail!(
                        "weixin sendmessage rejected (stale session, code {})",
                        code.unwrap_or_default()
                    );
                }
                Some(-2) => {
                    if rate_limit_retries < RATE_LIMIT_MAX_RETRIES {
                        rate_limit_retries += 1;
                        let delay = RATE_LIMIT_BASE_DELAY
                            * u32::try_from(1 << (rate_limit_retries - 1)).unwrap_or(u32::MAX);
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    bail!("weixin sendmessage rate limited (code -2)");
                }
                Some(code) => {
                    bail!("weixin sendmessage failed with code {code}");
                }
            }
        }
    }
}

impl Channel for WeixinChannel {
    fn tool_progress(
        &self,
        chat: &ChatKey,
        base: &mut ReplyContext,
    ) -> Option<(crate::acp::ToolObserver, BoxFuture<'_, ()>)> {
        const MAX_CALLS: usize = 3;
        let ReplyContext::Weixin {
            context_token,
            run_id,
        } = base
        else {
            return None;
        };
        if !self.tool_progress {
            return None;
        }
        let run = uuid::Uuid::new_v4();
        *run_id = Some(run);
        let token = context_token.clone();
        let peer = chat.chat_id.clone();
        let (tx, mut rx) = mpsc::channel(MAX_CALLS * 2);
        // Keep even completed IDs until the turn ends to coalesce repeated updates.
        // No agent-provided string crosses the queue.
        let mut calls = Vec::<(ToolCallId, &'static str, bool)>::new();
        let observe: crate::acp::ToolObserver = Box::new(move |id, kind, status| {
            let i = match calls.iter().position(|c| c.0 == *id) {
                Some(i) => i,
                None if calls.len() < MAX_CALLS && id.0.len() <= 1024 => {
                    let Some(kind) = kind else { return };
                    let name = match kind {
                        ToolKind::Read => "读取",
                        ToolKind::Edit | ToolKind::Delete | ToolKind::Move => "修改",
                        ToolKind::Execute => "执行",
                        ToolKind::Search => "搜索",
                        ToolKind::Fetch => "获取",
                        ToolKind::Think => "思考",
                        _ => "工具",
                    };
                    let i = calls.len();
                    calls.push((id.clone(), name, false));
                    let _ = tx.try_send((i, name, None));
                    i
                }
                _ => return,
            };
            let (_, name, finished) = &mut calls[i];
            let result = match status {
                Some(ToolCallStatus::Completed) => "completed",
                Some(ToolCallStatus::Failed) => "failed",
                _ => return,
            };
            if !*finished {
                *finished = true;
                let _ = tx.try_send((i, *name, Some(result)));
            }
        });
        let send = Box::pin(async move {
            while let Some((i, name, status)) = rx.recv().await {
                if rx.is_closed() {
                    break; // The collector finished or /stop closed it during the grace period.
                }
                let mut tool = json!({"tool_name":name,"tool_call_id":(i+1).to_string()});
                let (kind, key) = if let Some(status) = status {
                    tool["status"] = json!(status);
                    (12, "tool_call_result_item")
                } else {
                    (11, "tool_call_start_item")
                };
                let item = json!({"type":kind,"create_time_ms":jiff::Timestamp::now().as_millisecond(),
                    "is_completed":status.is_some(), (key):tool});
                // No retries, token invalidation, or quote history for best-effort events.
                let client = uuid::Uuid::new_v4().to_string();
                let post =
                    self.post_sendmessage(&peer, &item, token.as_deref(), &client, Some(run));
                if !matches!(tokio::time::timeout(Duration::from_secs(2), post).await, Ok(Ok(body)) if send_accepted(&body))
                {
                    break;
                }
            }
        });
        Some((observe, send))
    }

    fn send_typing<'a>(
        &'a self,
        chat: &'a ChatKey,
        context: Option<&'a ReplyContext>,
        active: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Err(error) = self.typing_inner(&chat.chat_id, context, active).await {
                self.tickets
                    .lock()
                    .await
                    .retain(|(id, _)| *id != chat.chat_id);
                tracing::debug!(%error,"weixin typing failed");
            }
        })
    }
    fn status(&self) -> &'static str {
        if self.paused.load(Ordering::Relaxed) {
            "paused (login expired, run weixin-login)"
        } else if self.retrying.load(Ordering::Relaxed) {
            "retrying (long poll)"
        } else if self.state.sync_read_only() {
            "running (weixin-sync.json unreadable, repair and restart)"
        } else if self.sync_dirty.load(Ordering::Relaxed) {
            "running (weixin-sync.json not saved, retrying)"
        } else {
            "running"
        }
    }

    fn kind(&self) -> ChannelKind {
        ChannelKind::Weixin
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
            let mut sync_buf = self.sync.lock().await.sync_buf.clone();

            while !shutdown.is_cancelled() {
                let poll_body = json!({
                    "get_updates_buf": sync_buf,
                    "base_info": base_info(),
                });
                let poll = self
                    .client
                    .post(format!("{}/ilink/bot/getupdates", self.base_url))
                    .headers(build_headers(Some(&self.token), true))
                    .timeout(POLL_TIMEOUT)
                    .json(&poll_body)
                    .send();

                let response = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    result = poll => result,
                };
                let response = match response {
                    Ok(response) => response,
                    Err(error) if error.is_timeout() => {
                        // A normal long-poll timeout: keep the cursor.
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "weixin long-poll request failed; backing off");
                        self.poll_backoff(&shutdown).await;
                        continue;
                    }
                };
                let status = response.status();
                let body: Value = match tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    result = response.json() => result,
                } {
                    Ok(body) => body,
                    Err(error) if error.is_timeout() => continue,
                    Err(error) => {
                        tracing::warn!(error = %error, "weixin long-poll response was not JSON; backing off");
                        self.poll_backoff(&shutdown).await;
                        continue;
                    }
                };
                let (code, _) = code_and_message(&body);
                if code == Some(-14) {
                    self.paused.store(true, Ordering::Relaxed);
                    tracing::error!(
                        "Weixin login expired (-14). Polling paused for one hour. Stop the daemon and run acpclaw weixin-login"
                    );
                    tokio::select! {
                        _ = shutdown.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_secs(3600)) => {}
                    }
                    self.paused.store(false, Ordering::Relaxed);
                    continue;
                }
                if !status.is_success() || code.is_some_and(|c| c != 0) {
                    tracing::warn!(
                        %status,?code,
                        "weixin long-poll rejected the request; keeping the previous cursor"
                    );
                    self.poll_backoff(&shutdown).await;
                    continue;
                }

                self.retrying.store(false, Ordering::Relaxed);
                let new_sync_buf = body
                    .get("get_updates_buf")
                    .and_then(value_to_string)
                    .unwrap_or_else(|| sync_buf.clone());
                let cursor_changed = new_sync_buf != sync_buf;
                let mut tokens_changed = false;

                for raw in body["msgs"].as_array().into_iter().flatten() {
                    let from_user_id = raw
                        .get("from_user_id")
                        .and_then(value_to_string)
                        .unwrap_or_default();
                    if from_user_id.trim().is_empty()
                        || !crate::config::admits(self.allow_from.as_deref(), &from_user_id)
                    {
                        continue;
                    }
                    if message_type(raw) == Some(2) {
                        // Bot echo / non-user message.
                        continue;
                    }
                    let context_token = raw
                        .get("context_token")
                        .and_then(value_to_string)
                        .filter(|token| !token.is_empty());
                    if let Some(token) = &context_token {
                        self.sync
                            .lock()
                            .await
                            .context_tokens
                            .insert(from_user_id.clone(), token.clone());
                        tokens_changed = true;
                    }
                    let text = extract_text(raw);
                    let mut attachments = Vec::new();
                    for entry in raw["item_list"].as_array().into_iter().flatten() {
                        match self.attachment(entry) {
                            Ok(Some(attachment)) => attachments.push(attachment),
                            Ok(None) => (),
                            Err(_) => {
                                tracing::warn!("invalid weixin attachment");
                                attachments.push(InboundAttachment::unavailable(&self.client));
                            }
                        }
                    }
                    let chat = ChatKey {
                        channel: ChannelKind::Weixin,
                        chat_type: ChatType::Dm,
                        chat_id: from_user_id.clone(),
                    };
                    let quote = quotation(raw, &chat, &self.quotes);
                    if text.is_empty() && attachments.is_empty() && quote.is_none() {
                        continue;
                    }
                    let items = raw["item_list"].as_array().into_iter().flatten();
                    let msg_id = message_id(&raw["message_id"])
                        .or_else(|| items.clone().find_map(|i| message_id(&i["msg_id"])));
                    if let Some(id) = msg_id.as_ref() {
                        let summary = if !text.trim().is_empty() {
                            Some(super::quotes::summary("", &text))
                        } else {
                            items.into_iter().find_map(|i| item_summary(i, None))
                        };
                        if let Some(summary) = summary {
                            self.quotes.remember(&chat, id, summary);
                        }
                    }
                    let msg_id = msg_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                    let inbound_message = InboundMessage {
                        quote,
                        attachments,
                        chat,
                        peer_id: from_user_id,
                        msg_id,
                        text,
                        reply_context: Some(ReplyContext::Weixin {
                            context_token,
                            run_id: None,
                        }),
                    };
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Ok(()),
                        sent = inbound.send(inbound_message) => {
                            if sent.is_err() {
                                // Router is gone; stop without advancing
                                // the persisted cursor past this batch.
                                return Ok(());
                            }
                        }
                    }
                }

                sync_buf = new_sync_buf;
                if !self.state.sync_read_only()
                    && (cursor_changed || tokens_changed || self.sync_dirty.load(Ordering::Relaxed))
                {
                    // Cursor and latest peer tokens are saved together,
                    // after the batch was handed off.
                    let mut sync = self.sync.lock().await;
                    sync.sync_buf.clone_from(&sync_buf);
                    let result = self
                        .state
                        .save_sync(self.account_id.clone(), sync.clone())
                        .await;
                    let dirty = self.sync_dirty.swap(result.is_err(), Ordering::Relaxed);
                    if !dirty && let Err(error) = result {
                        tracing::warn!(%error, "Weixin cursor only in memory, retrying on next successful poll");
                    }
                }
            }
            Ok(())
        })
    }

    fn strip_markdown(&self) -> bool {
        self.markdown_mode == WeixinMarkdownMode::Strip
    }

    fn send_chunk(&self, message: OutboundMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.send_inner(
                message.chat.chat_id,
                message.reply_context,
                json!({"type":1,"text_item":{"text":message.text}}),
                None,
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
            let item = self.upload(&chat.chat_id, &path).await?;
            self.send_inner(
                chat.chat_id,
                context,
                item,
                path.path.file_name().and_then(|n| n.to_str()),
            )
            .await
        })
    }
}

/// Build the Weixin channel from configuration plus shared state.
///
/// An explicit `token`/`token_env` wins with `account_id`;
/// otherwise the credentials saved by `weixin-login`
/// are used, together with their returned base URL when present.
pub fn build(config: WeixinConfig, state: Arc<dyn StateStore>) -> Result<Arc<dyn Channel>> {
    config.validate_base_url()?;
    let (token, account_id, base_url) = match config.resolved_token()? {
        Some(token) => (
            token,
            config
                .account_id
                .context("channels.weixin.account_id: required with an explicit token")?,
            config.base_url,
        ),
        None => {
            let saved = state.credentials()?.context(
                "channels.weixin.token: no token or token_env configured and no saved login found (run `acpclaw weixin-login`)",
            )?;
            if config
                .account_id
                .as_ref()
                .is_some_and(|id| id != &saved.account_id)
            {
                bail!(
                    "channels.weixin.account_id: selector does not match the saved credentials account"
                );
            }
            let base_url = saved
                .base_url
                .filter(|url| !url.trim().is_empty())
                .unwrap_or(config.base_url);
            (saved.bot_token, saved.account_id, base_url)
        }
    };
    let base_url = normalize_base_url(&base_url);
    if token.trim().is_empty() {
        bail!("channels.weixin.token: token must not be blank");
    }
    reqwest::header::HeaderValue::from_str(&token)
        .context("channels.weixin.token: invalid header value")?;
    crate::config::validate_http_url(&base_url, "channels.weixin.base_url")?;
    if account_id.trim().is_empty() {
        bail!("channels.weixin.account_id: account id must not be blank");
    }

    let sync = state.sync(&account_id)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("weixin channel: cannot build HTTP client")?;
    Ok(Arc::new(WeixinChannel {
        allow_from: config.allow_from,
        quotes: Default::default(),
        paused: Default::default(),
        retrying: Default::default(),
        sync_dirty: Default::default(),
        markdown_mode: config.markdown_mode,
        tool_progress: config.tool_progress,
        client,
        base_url,
        cdn_base_url: normalize_base_url(&config.cdn_base_url),
        token,
        account_id,
        state,
        sync: Mutex::new(sync),
        tickets: Default::default(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_weixin_quotes_and_voice_never_become_commands() {
        let mut cases = crate::test_inputs::Cases(0xb113_417f);
        let cache = super::super::quotes::Quotes::default();
        let chat = ChatKey {
            channel: ChannelKind::Weixin,
            chat_type: ChatType::Dm,
            chat_id: "me".into(),
        };
        let other = ChatKey {
            chat_id: "elsewhere".into(),
            ..chat.clone()
        };
        for _ in 0..600 {
            let id = cases.next() | (1 << 63);
            let value = cases.text(&["\n/approve abc", "/stop", "file.png", "MEDIA:", "🦀"]);
            let msg = json!({"item_list":[{"type":1,"text_item":{"text":"/stop"},"ref_msg":{"svr_id":id}}]});
            let expected = super::super::quotes::summary("", &value);
            cache.remember(&chat, &id.to_string(), expected.clone());
            assert_eq!(quotation(&msg, &chat, &cache), Some(expected));
            assert_eq!(
                quotation(&msg, &other, &cache).unwrap(),
                super::super::quotes::MISS
            );
            assert_eq!(extract_text(&msg), "/stop");
            let msg = json!({"item_list":[{"type":1,"text_item":{"text":"/"}},{"type":3,"voice_item":{"text":format!("stop {value}")},"ref_msg":{"message_item":{"type":4,"file_item":{"file_name":value}}}}]});
            assert!(crate::router::parse_command(&extract_text(&msg)).is_none());
            let quote = quotation(&msg, &chat, &cache).unwrap();
            assert!(quote.starts_with("[引用文件: ") && quote.chars().count() <= 500);
            assert!(!quote.chars().any(char::is_control));
        }
    }

    #[test]
    fn media_key_encodings() {
        let key = [0xabu8; 16];
        for encoded in [
            BASE64_STANDARD.encode(key),
            BASE64_STANDARD.encode(media::hex(&key)),
        ] {
            assert_eq!(
                parse_aes_key(&json!({"media":{"aes_key":encoded}})).unwrap(),
                Some(key)
            );
        }
        assert_eq!(parse_aes_key(&json!({"media":{}})).unwrap(), None);
        assert!(parse_aes_key(&json!({"media":{"aes_key":"YWJj"}})).is_err());
        assert!(parse_aes_key(&json!({"aeskey":"zz".repeat(16)})).is_err());
    }

    #[test]
    fn stale_session_predicates() {
        assert!(is_stale_session(Some(-14), ""));
        assert!(is_stale_session(Some(-14), "whatever"));
        assert!(is_stale_session(Some(-2), "prepare failed"));
        assert!(is_stale_session(Some(-2), "Prepare Failed: retry"));
        assert!(is_stale_session(Some(-2), "unknown error"));
        assert!(is_stale_session(Some(-2), "session unknown error occurred"));
        assert!(!is_stale_session(Some(-2), "too many requests"));
        assert!(!is_stale_session(Some(0), "prepare failed"));
        assert!(!is_stale_session(None, "prepare failed"));
    }

    #[test]
    fn code_extraction_prefers_nonzero_ret_then_errcode() {
        assert_eq!(code_and_message(&json!({"ret": 0})).0, Some(0));
        assert_eq!(
            code_and_message(&json!({"ret": 0, "errcode": 0})).0,
            Some(0)
        );
        assert_eq!(code_and_message(&json!({"ret": -14})).0, Some(-14));
        assert_eq!(
            code_and_message(&json!({"ret": 0, "errcode": -2})).0,
            Some(-2)
        );
        assert_eq!(
            code_and_message(&json!({"errcode": -2, "errmsg": "x"})).0,
            Some(-2)
        );
        assert_eq!(code_and_message(&json!({})).0, None);
    }

    #[test]
    fn extract_text_only_from_text_items() {
        let message = json!({
            "item_list": [
                {"type": 1, "text_item": {"text": "hello "}},
                {"type": 2, "text_item": {"text": "ignored"}},
                {"type": 1, "text_item": {"text": "world"}},
                {"type": 1},
            ]
        });
        assert_eq!(extract_text(&message), "hello world");
        assert_eq!(extract_text(&json!({})), "");
    }

    #[test]
    fn message_type_accepts_both_spellings() {
        assert_eq!(message_type(&json!({"msg_type": 1})), Some(1));
        assert_eq!(message_type(&json!({"message_type": 2})), Some(2));
        assert_eq!(
            message_type(&json!({"message_type": 2, "msg_type": 1})),
            Some(2)
        );
        assert_eq!(message_type(&json!({})), None);
    }

    #[test]
    fn wechat_uin_is_base64_of_a_decimal_number() {
        let decoded = BASE64_STANDARD.decode(wechat_uin()).unwrap();
        let text = String::from_utf8(decoded).unwrap();
        assert!(text.parse::<u32>().is_ok(), "{text}");
    }
}
