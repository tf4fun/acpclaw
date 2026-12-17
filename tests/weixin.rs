mod support;

use acpclaw::{
    channels::weixin,
    config::WeixinConfig,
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
        account_id: Some("bot".into()),
        token: Some("secret".into()),
        ..Default::default()
    }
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
