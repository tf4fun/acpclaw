mod support;

use acpclaw::{
    channels::weixin,
    config::{WeixinConfig, WeixinMarkdownMode},
    state,
    types::{ChannelKind, ChatKey, ChatType, OutboundMessage, ReplyContext},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use std::{os::unix::fs::PermissionsExt, time::Duration};
use support::{Http, Request, bounded};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn config(http: &Http) -> WeixinConfig {
    WeixinConfig {
        enabled: true,
        base_url: http.url.clone(),
        cdn_base_url: http.url.clone(),
        account_id: Some("bot".into()),
        token: Some("secret".into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn markdown_strip_and_raw() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let store = state::open(dir.path()).await.unwrap();
        for (mode, expected) in [
            (Default::default(), "【hello】"),
            (WeixinMarkdownMode::Raw, "# **hello**"),
        ] {
            let mut cfg = config(&http);
            cfg.markdown_mode = mode;
            let channel = weixin::build(cfg, store.clone()).unwrap();
            let message = OutboundMessage {
                text: "# **hello**".into(),
                ..reply()
            };
            let server = async {
                let req = post(&http, "sendmessage").await;
                assert_eq!(
                    req.body["msg"]["item_list"][0]["text_item"]["text"],
                    expected
                );
                req.reply(200, json!({"ret":0})).await;
            };
            let (result, ()) = tokio::join!(channel.send(message), server);
            result.unwrap();
        }
    })
    .await;
}

#[tokio::test]
async fn encrypted_image_inbox_and_native_upload() {
    use acpclaw::media;
    let scenario = async {
        let http = Http::bind().await;
        let cdn = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(&http);
        cfg.cdn_base_url = cdn.url.clone();
        let channel = weixin::build(cfg, state::open(dir.path()).await.unwrap()).unwrap();
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<acpclaw::types::InboundMessage>(4);
        let plain = b"0123456789abcdef";
        let key = [7u8; 16];
        let inbound = async {
            post(&http, "getupdates")
                .await
                .reply(
                    200,
                    json!({"ret":0,"msgs":[{
                        "from_user_id":"peer","message_id":"a","item_list":[
                            {"type":2,"image_item":{"aeskey":media::hex(&key),"media":{
                                "aes_key":"ignored","encrypt_query_param":"a+b/="}}}
                        ]
                    }]}),
                )
                .await;
            let message = rx.recv().await.unwrap();
            assert_eq!(message.text, "");
            let _pending = post(&http, "getupdates").await;
            stop.cancel();
            let download = async {
                let req = cdn
                    .expect("GET /download?encrypted_query_param=a%2Bb%2F%3D")
                    .await;
                assert!(!req.headers.contains_key("authorization"));
                req.raw(
                    200,
                    "Content-Type: application/octet-stream",
                    &media::encrypt(plain.to_vec(), key),
                )
                .await;
            };
            let (path, ()) = tokio::join!(message.attachments[0].save(dir.path()), download);
            let path = path.unwrap();
            assert_eq!(path.parent().unwrap(), dir.path().join(".inbox"));
            assert_eq!(std::fs::read(&path).unwrap(), plain);
            path
        };
        let (run, path) = tokio::join!(channel.run(tx, stop.clone()), inbound);
        run.unwrap();
        let (text, mut paths) = media::extract(&format!("MEDIA:{}", path.display()), dir.path());
        assert!(text.is_empty());
        let server = async {
            let req = post(&http, "getuploadurl").await;
            let hex = req.body["aeskey"].as_str().unwrap().to_string();
            let filekey = req.body["filekey"].as_str().unwrap().to_string();
            assert_eq!(hex.len(), 32);
            assert_eq!(filekey.len(), 32);
            let key =
                std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap());
            assert_eq!(media::hex(&key), hex);
            assert_eq!(req.body["rawfilemd5"], "4032af8d61035123906e58e067140cc5");
            assert_eq!(req.body["rawsize"], 16);
            assert_eq!(req.body["filesize"], 32);
            assert_eq!(req.body["media_type"], 1);
            assert_eq!(req.body["to_user_id"], "peer");
            assert_eq!(req.body["no_need_thumb"], true);
            req.reply(200, json!({"ret":0,"upload_param":"a+b="})).await;
            let req = cdn
                .expect(&format!(
                    "POST /upload?encrypted_query_param=a%2Bb%3D&filekey={filekey}"
                ))
                .await;
            assert_eq!(req.headers["content-type"], "application/octet-stream");
            assert!(!req.headers.contains_key("authorization"));
            assert_eq!(media::decrypt(req.bytes.clone(), key).unwrap(), plain);
            req.raw(200, "x-encrypted-param: downloaded", b"").await;
            for stale in [true, false] {
                let req = post(&http, "sendmessage").await;
                let msg = &req.body["msg"];
                assert_eq!(msg.get("context_token").is_some(), stale);
                assert_eq!(
                    msg["item_list"],
                    json!([{"type":2,"image_item":{"mid_size":32,
                        "media":{"encrypt_query_param":"downloaded","encrypt_type":1,"aes_key":STANDARD.encode(&hex)}
                    }}])
                );
                req.reply(200, json!({"ret":if stale {-14} else {0}})).await;
            }
        };
        let msg = reply();
        let (result, ()) = tokio::join!(
            channel.send_media(msg.chat, msg.reply_context, paths.pop().unwrap()),
            server
        );
        result.unwrap();
    };
    bounded(scenario).await;
}

fn check_app(req: &Request) {
    assert_eq!(req.headers["ilink-app-id"], "bot");
    assert_eq!(req.headers["ilink-app-clientversion"], "131584");
}

async fn post(http: &Http, endpoint: &str) -> Request {
    let req = http.expect(&format!("POST /ilink/bot/{endpoint}")).await;
    check_app(&req);
    assert_eq!(req.headers["authorizationtype"], "ilink_bot_token");
    assert_eq!(req.headers["authorization"], "Bearer secret");
    assert_eq!(req.headers["content-type"], "application/json");
    let uin = STANDARD.decode(&req.headers["x-wechat-uin"]).unwrap();
    std::str::from_utf8(&uin).unwrap().parse::<u32>().unwrap();
    assert_eq!(req.body["base_info"], json!({"channel_version":"2.2.0"}));
    req
}

#[tokio::test]
async fn qr_confirmation_and_expiry() {
    bounded(async {
        let http = Http::bind().await;
        let cfg = WeixinConfig { base_url: http.url.clone(), ..Default::default() };
        let dir = tempfile::tempdir().unwrap();
        for confirmed in [true,false] {
            let store = state::open(dir.path()).await.unwrap();
            let server = async {
                let req = http.expect("GET /ilink/bot/get_bot_qrcode?bot_type=3").await;
                check_app(&req);
                req.reply(200,json!({"qrcode":"a+b","qrcode_img_content":"https://example.org/qr"})).await;
                let path = "GET /ilink/bot/get_qrcode_status?qrcode=a%2Bb";
                if confirmed {
                    for status in ["wait","scaned"] {
                        http.expect(path).await.reply(200,json!({"status":status})).await;
                    }
                    http.expect(path).await.reply(200,json!({"status":"confirmed","bot_token":"secret",
                        "ilink_bot_id":"bot","ilink_user_id":"user","baseurl":format!("{}/new/",http.url)})).await;
                } else {
                    http.expect(path).await.reply(200,json!({"status":"expired"})).await;
                }
            };
            let (result,()) = tokio::join!(weixin::login(&cfg,store),server);
            if confirmed { result.unwrap(); } else { assert!(result.unwrap_err().to_string().contains("expired")); }
            let saved = state::open(dir.path()).await.unwrap().credentials().unwrap().unwrap();
            assert_eq!((saved.bot_token.as_str(),saved.account_id.as_str(),saved.ilink_user_id.as_str()),("secret","bot","user"));
            assert_eq!(saved.base_url.unwrap(),format!("{}/new", http.url));
            assert_eq!(dir.path().join("weixin-credentials.json").metadata().unwrap().permissions().mode() & 0o777,0o600);
        }
    }).await;
}

fn reply() -> OutboundMessage {
    OutboundMessage {
        chat: ChatKey {
            channel: ChannelKind::Weixin,
            chat_type: ChatType::Dm,
            chat_id: "peer".into(),
        },
        text: "reply".into(),
        reply_context: ReplyContext::Weixin {
            context_token: Some("old".into()),
        },
    }
}

#[tokio::test]
async fn poll_persists_cursor_and_preserves_new_tokens_during_stale_cleanup() {
    let http = Http::bind().await;
    let dir = tempfile::tempdir().unwrap();
    for restart in [false, true] {
        let store = state::open(dir.path()).await.unwrap();
        let channel = weixin::build(config(&http), store.clone()).unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let stop = CancellationToken::new();
        let poll = channel.run(tx, stop.clone());
        let server = async {
            let req = bounded(post(&http, "getupdates")).await;
            if restart {
                assert_eq!(req.body["get_updates_buf"], "second");
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(42)).await;
                tokio::time::resume();
                let retry = bounded(post(&http, "getupdates")).await;
                assert_eq!(retry.body["get_updates_buf"], "second");
                stop.cancel();
                return;
            }
            assert_eq!(req.body["get_updates_buf"], "");
            let msg = |id, token: &str| {
                json!({"msg_type":1,"message_id":id,"from_user_id":"peer","context_token":token,
                "item_list":[{"type":1,"text_item":{"text":"hi"}},{"type":2,"text_item":{"text":"ignored"}},{"type":1,"text_item":{"text":"!"}}]})
            };
            let mut echo = msg(0, "echo");
            echo["message_type"] = json!(2);
            req.reply(
                200,
                json!({"ret":0,"get_updates_buf":"first","msgs":[echo,msg(1,"current")]}),
            )
            .await;
            let next = bounded(post(&http, "getupdates")).await;
            assert_eq!(next.body["get_updates_buf"], "first");
            let inbound = rx.try_recv().unwrap();
            assert_eq!(
                (
                    inbound.msg_id.as_str(),
                    inbound.text.as_str(),
                    inbound.peer_id.as_str()
                ),
                ("1", "hi!", "peer")
            );
            assert!(rx.try_recv().is_err());
            assert_eq!(store.sync("bot").unwrap().context_tokens["peer"], "current");
            let reject = async {
                let send = post(&http, "sendmessage").await;
                assert_eq!(send.body["msg"]["context_token"], "current");
                next.reply(
                    200,
                    json!({"ret":0,"get_updates_buf":"second","msgs":[msg(2,"new")]}),
                )
                .await;
                let _held = post(&http, "getupdates").await;
                send.reply(200, json!({"ret":-14})).await;
                let retry = post(&http, "sendmessage").await;
                assert!(retry.body["msg"].get("context_token").is_none());
                retry.reply(200, json!({"ret":0})).await;
            };
            let (result, ()) = bounded(async { tokio::join!(channel.send(reply()), reject) }).await;
            result.unwrap();
            stop.cancel();
        };
        let (result, ()) = tokio::join!(poll, server);
        result.unwrap();
        let saved = state::open(dir.path()).await.unwrap().sync("bot").unwrap();
        assert_eq!(saved.sync_buf, "second");
        assert_eq!(saved.context_tokens["peer"], "new");
        assert_eq!(
            dir.path()
                .join("weixin-sync.json")
                .metadata()
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[tokio::test]
async fn stale_retry_once_and_bounded_rate_limits() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        for (error, rate, success) in [
            (json!({"ret":-1,"errcode":-14}), false, true),
            (json!({"ret":-2,"errmsg":"prepare failed"}), false, true),
            (
                json!({"ret":0,"errcode":-2,"msg":"unknown error"}),
                false,
                false,
            ),
            (json!({"ret":-2,"errmsg":"too many requests"}), true, false),
        ] {
            let server = async {
                let mut id = None;
                for i in 0..if rate { 4 } else { 2 } {
                    let req = post(&http, "sendmessage").await;
                    let msg = &req.body["msg"];
                    let uuid = uuid::Uuid::parse_str(msg["client_id"].as_str().unwrap()).unwrap();
                    assert_eq!(*id.get_or_insert(uuid), uuid);
                    assert_eq!(msg["from_user_id"], "");
                    assert_eq!(msg["to_user_id"], "peer");
                    assert_eq!(msg["message_state"], 2);
                    assert_eq!(msg["message_type"], 2);
                    assert_eq!(
                        msg["item_list"],
                        json!([{"type":1,"text_item":{"text":"reply"}}])
                    );
                    if rate || i == 0 {
                        assert_eq!(msg["context_token"], "old");
                    } else {
                        assert!(msg.get("context_token").is_none());
                    }
                    req.reply(
                        200,
                        if success && i == 1 {
                            json!({"ret":0})
                        } else {
                            error.clone()
                        },
                    )
                    .await;
                }
            };
            let (result, ()) = tokio::join!(channel.send(reply()), server);
            assert_eq!(result.is_ok(), success);
        }
    })
    .await;
}
