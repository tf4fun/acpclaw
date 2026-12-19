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
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use futures::future::BoxFuture;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use super::Channel;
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

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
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

fn is_rate_limit(code: Option<i64>, message: &str) -> bool {
    code == Some(-2) && !is_stale_session(code, message)
}

/// Concatenate the text of every `type == 1` item in `item_list`.
fn extract_text(message: &Value) -> String {
    let Some(items) = message.get("item_list").and_then(Value::as_array) else {
        return String::new();
    };
    let mut text = String::new();
    for item in items {
        if item.get("type").and_then(Value::as_i64) != Some(1) {
            continue;
        }
        if let Some(part) = item
            .get("text_item")
            .and_then(|text_item| text_item.get("text"))
            .and_then(value_to_string)
        {
            text.push_str(&part);
        }
    }
    text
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
                state
                    .save_credentials(WeixinCredentials {
                        bot_token,
                        account_id: account_id.clone(),
                        ilink_user_id,
                        base_url: Some(confirmed_base_url.unwrap_or(base_url)),
                    })
                    .await?;
                println!("Weixin login confirmed for account {account_id}; credentials saved.");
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
    markdown_mode: WeixinMarkdownMode,
    tickets: Mutex<std::collections::HashMap<String, String>>,
    client: reqwest::Client,
    base_url: String,
    cdn_base_url: String,
    token: String,
    account_id: String,
    state: Arc<dyn StateStore>,
    sync: Mutex<WeixinSync>,
}

impl WeixinChannel {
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
        let cached = self.tickets.lock().await.get(peer).cloned();
        let ticket = match cached {
            Some(ticket) => ticket,
            None if !active => return Ok(()),
            None => {
                let token = match context {
                    Some(ReplyContext::Weixin {
                        context_token: Some(token),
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
                self.tickets
                    .lock()
                    .await
                    .insert(peer.into(), ticket.clone());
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

    async fn send_inner(&self, peer_id: String, context: ReplyContext, item: Value) -> Result<()> {
        let mut context_token = self
            .sync
            .lock()
            .await
            .context_tokens
            .get(&peer_id)
            .cloned()
            .or_else(|| match &context {
                ReplyContext::Weixin {
                    context_token: Some(token),
                } if !token.trim().is_empty() => Some(token.clone()),
                _ => None,
            });
        let client_id = uuid::Uuid::new_v4().to_string();
        let mut rate_limit_retries = 0usize;
        let mut stale_retry = false;

        loop {
            let body = self
                .post_sendmessage(&peer_id, &item, context_token.as_deref(), &client_id)
                .await?;
            let (code, server_message) = code_and_message(&body);
            match code {
                Some(0) if body["ret"] == 0 && body.get("errcode").is_none_or(|c| c == 0) => {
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
                Some(_) if is_rate_limit(code, &server_message) => {
                    if rate_limit_retries < RATE_LIMIT_MAX_RETRIES {
                        rate_limit_retries += 1;
                        let delay = RATE_LIMIT_BASE_DELAY
                            * u32::try_from(1 << (rate_limit_retries - 1)).unwrap_or(u32::MAX);
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    bail!(
                        "weixin sendmessage rate limited (code {})",
                        code.unwrap_or_default()
                    );
                }
                Some(code) => {
                    bail!("weixin sendmessage failed with code {code}");
                }
            }
        }
    }
}

impl Channel for WeixinChannel {
    fn send_typing<'a>(
        &'a self,
        chat: &'a ChatKey,
        context: Option<&'a ReplyContext>,
        active: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Err(error) = self.typing_inner(&chat.chat_id, context, active).await {
                self.tickets.lock().await.remove(&chat.chat_id);
                tracing::debug!(%error,"weixin typing failed");
            }
        })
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
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(POLL_ERROR_BACKOFF) => {}
                        }
                        continue;
                    }
                };
                if !response.status().is_success() {
                    tracing::warn!(
                        status = %response.status(),
                        "weixin long-poll returned a non-success status; backing off"
                    );
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(POLL_ERROR_BACKOFF) => {}
                    }
                    continue;
                }
                let body: Value = match tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    result = response.json() => result,
                } {
                    Ok(body) => body,
                    Err(error) if error.is_timeout() => continue,
                    Err(error) => {
                        tracing::warn!(error = %error, "weixin long-poll response was not JSON; backing off");
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(POLL_ERROR_BACKOFF) => {}
                        }
                        continue;
                    }
                };
                let (code, _) = code_and_message(&body);
                if let Some(code) = code.filter(|code| *code != 0) {
                    tracing::warn!(
                        code,
                        "weixin long-poll rejected the request; keeping the previous cursor"
                    );
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(POLL_ERROR_BACKOFF) => {}
                    }
                    continue;
                }

                let new_sync_buf = body
                    .get("get_updates_buf")
                    .and_then(value_to_string)
                    .unwrap_or_else(|| sync_buf.clone());
                let cursor_changed = new_sync_buf != sync_buf;
                let mut tokens_changed = false;

                let messages: Vec<Value> = body
                    .get("msgs")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                for raw in &messages {
                    let from_user_id = raw
                        .get("from_user_id")
                        .and_then(value_to_string)
                        .unwrap_or_default();
                    if from_user_id.trim().is_empty() {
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
                            Err(_) => tracing::warn!("invalid weixin attachment"),
                        }
                    }
                    if text.is_empty() && attachments.is_empty() {
                        continue;
                    }
                    let msg_id = raw
                        .get("message_id")
                        .and_then(value_to_string)
                        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                    let inbound_message = InboundMessage {
                        attachments,
                        chat: ChatKey {
                            channel: ChannelKind::Weixin,
                            chat_type: ChatType::Dm,
                            chat_id: from_user_id.clone(),
                        },
                        peer_id: from_user_id,
                        msg_id,
                        text,
                        reply_context: Some(ReplyContext::Weixin { context_token }),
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
                if cursor_changed || tokens_changed {
                    // Cursor and latest peer tokens are saved together,
                    // after the batch was handed off.
                    let mut sync = self.sync.lock().await;
                    sync.sync_buf.clone_from(&sync_buf);
                    self.state
                        .save_sync(self.account_id.clone(), sync.clone())
                        .await?;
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
            self.send_inner(chat.chat_id, context, item).await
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
    let saved = state.credentials()?;
    let (token, account_id, base_url) = match config.resolved_token()? {
        Some(token) => {
            let account_id = config
                .account_id
                .clone()
                .context("channels.weixin.account_id: required with an explicit token")?;
            (token, account_id, normalize_base_url(&config.base_url))
        }
        None => {
            let saved = saved.context(
                "channels.weixin.token: no token or token_env configured and no saved login found (run `acpclaw weixin-login`)",
            )?;
            if let Some(selector) = &config.account_id {
                if selector != &saved.account_id {
                    bail!(
                        "channels.weixin.account_id: selector does not match the saved credentials account"
                    );
                }
            }
            let base_url = saved
                .base_url
                .clone()
                .filter(|url| !url.trim().is_empty())
                .unwrap_or_else(|| config.base_url.clone());
            (
                saved.bot_token.clone(),
                saved.account_id.clone(),
                normalize_base_url(&base_url),
            )
        }
    };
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
        markdown_mode: config.markdown_mode,
        client,
        base_url: normalize_base_url(&base_url),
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
        assert!(is_rate_limit(Some(-2), "too many requests"));
        assert!(!is_rate_limit(Some(-2), "prepare failed"));
        assert!(!is_rate_limit(Some(-14), ""));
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
