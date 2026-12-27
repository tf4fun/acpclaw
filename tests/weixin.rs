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
            run_id: None,
            context_token: Some("old".into()),
        },
    }
}

#[tokio::test]
async fn failed_cursor_write_does_not_end_polling_or_repeat_the_batch() {
    bounded(async {
        let http=Http::bind().await;
        let dir=tempfile::tempdir().unwrap();
        let store=state::open(dir.path()).await.unwrap();
        let channel=weixin::build(config(&http),store.clone()).unwrap();
        let path=dir.path().join("weixin-sync.json");
        std::fs::create_dir(&path).unwrap();
        let (tx,mut rx)=mpsc::channel::<acpclaw::types::InboundMessage>(8);
        let stop=CancellationToken::new();
        let server=async {
            post(&http,"getupdates").await.reply(200,json!({"ret":0,"get_updates_buf":"next","msgs":[{
                "message_id":"a","from_user_id":"peer","item_list":[{"type":1,"text_item":{"text":"test"}}]
            }]})).await;
            assert_eq!(rx.recv().await.unwrap().text,"test");
            let poll=post(&http,"getupdates").await;
            assert_eq!(poll.body["get_updates_buf"],"next");
            assert!(channel.status().contains("weixin-sync.json"));
            std::fs::remove_dir(&path).unwrap();
            poll.reply(200,json!({"ret":0,"get_updates_buf":"next","msgs":[]})).await;
            let _held=post(&http,"getupdates").await;
            assert!(rx.try_recv().is_err());
            assert_eq!(store.sync("bot").unwrap().sync_buf,"next");
            assert_eq!(channel.status(),"running");
        };
        let poll=channel.run(tx,stop.clone());
        tokio::pin!(poll);
        tokio::select! {
            result=&mut poll=>panic!("poll ended during storage outage: {result:?}"),
            ()=server=>stop.cancel()
        }
        poll.await.unwrap();
    }).await;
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
        let ok = json!({"ret":0});
        let limited = json!({"ret":-2,"errmsg":"too many requests"});
        let unknown = json!({"ret":0,"errcode":-2,"msg":"unknown error"});
        for (first, retry) in [
            (json!({"ret":-1,"errcode":-14}), &ok),
            (json!({"ret":-2,"errmsg":"prepare failed"}), &ok),
            // The only tokenless attempt must not start a new backoff loop.
            (
                json!({"ret":-2,"message":"Prepare Failed: retry"}),
                &limited,
            ),
            (unknown.clone(), &unknown),
            (limited.clone(), &limited),
        ] {
            let rate = first == limited;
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
                    let response = if i == 0 { &first } else { retry };
                    req.reply(200, response.clone()).await;
                }
            };
            let (result, ()) = tokio::join!(channel.send(reply()), server);
            if *retry == ok {
                result.unwrap();
            } else {
                let reason = if rate {
                    "rate limited"
                } else {
                    "tokenless retry failed"
                };
                assert!(result.unwrap_err().to_string().contains(reason));
            }
        }
    })
    .await;
}

#[tokio::test]
async fn send_accepts_success_without_ret_and_rejects_failures() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        for (status, body, ok) in [
            (200, json!({}), true),
            (200, json!({"message_id":"123"}), true),
            (201, json!({"errcode":0}), true),
            (500, json!({}), false),
            (200, json!({"errcode":42}), false),
            (200, json!({"ret":-1}), false),
        ] {
            let (result, ()) = tokio::join!(channel.send(reply()), async {
                post(&http, "sendmessage").await.reply(status, body).await;
            });
            assert_eq!(result.is_ok(), ok, "{result:?}");
        }
    })
    .await;
}

#[tokio::test]
async fn denied_senders_do_not_accumulate_weixin_tokens_or_block_the_cursor() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let store = state::open(dir.path()).await.unwrap();
        let mut cfg = config(&http);
        cfg.allow_from = Some(vec!["me".into()]);
        let channel = weixin::build(cfg, store.clone()).unwrap();
        let (tx, mut rx) = mpsc::channel::<acpclaw::types::InboundMessage>(256);
        let stop = CancellationToken::new();
        let server = async {
            let msgs=(0..=150).map(|n|json!({"message_id":n,
                "from_user_id":if n==150{"me".into()}else{format!("denied-{n}")},
                "context_token":"synthetic","item_list":[{"type":1,"text_item":{"text":"hello"}}]
            })).collect::<Vec<_>>();
            post(&http, "getupdates")
                .await
                .reply(200, json!({"ret":0,"msgs":msgs,"get_updates_buf":"next"}))
                .await;
            let _next = post(&http, "getupdates").await;
            let sync = store.sync("bot").unwrap();
            assert_eq!(sync.sync_buf, "next");
            assert_eq!(sync.context_tokens.len(), 1);
            assert_eq!(sync.context_tokens["me"], "synthetic");
            assert_eq!(rx.try_recv().unwrap().peer_id, "me");
            assert!(rx.try_recv().is_err());
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn typing_tickets_expire_from_the_cache_after_128_other_senders() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        for n in (0..=128).chain([0]) {
            let chat = ChatKey {
                channel: ChannelKind::Weixin,
                chat_type: ChatType::Dm,
                chat_id: format!("peer-{n}"),
            };
            let server = async {
                post(&http, "getconfig")
                    .await
                    .reply(200, json!({"typing_ticket":"mock"}))
                    .await;
                post(&http, "sendtyping")
                    .await
                    .reply(200, json!({"ret":0}))
                    .await;
            };
            tokio::join!(channel.send_typing(&chat, None, true), server);
        }
    })
    .await;
}

#[tokio::test]
async fn rejected_poll_reports_retry_until_a_valid_response() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        let stop = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let server = async {
            post(&http, "getupdates")
                .await
                .reply(503, json!({"ret":-1}))
                .await;
            let retry = post(&http, "getupdates").await;
            assert!(channel.status().contains("retry"), "{}", channel.status());
            retry.reply(200, json!({"ret":0})).await;
            let _next = post(&http, "getupdates").await;
            assert_eq!(channel.status(), "running");
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn malformed_weixin_attachment_still_prevents_command_dispatch() {
    bounded(async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<acpclaw::types::InboundMessage>(1);
        let server = async {
            post(&http,"getupdates").await.reply(200,json!({"ret":0,"msgs":[{
                "from_user_id":"peer","message_id":"1","item_list":[
                    {"type":1,"text_item":{"text":"/new"}},{"type":2,"image_item":{"aeskey":"bad"}}
                ]
            }]})).await;
            let m = rx.recv().await.unwrap();
            assert_eq!(m.text, "/new");
            assert_eq!(m.attachments.len(), 1);
            assert!(m.attachments[0].save(dir.path()).await.is_err());
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn expired_login_pauses_polling_and_shutdown_interrupts_pause() {
    for status in [200, 401] {
        bounded(async {
            let http = Http::bind().await;
            let dir = tempfile::tempdir().unwrap();
            let channel =
                weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
            let stop = CancellationToken::new();
            let (tx, _rx) = mpsc::channel(1);
            let server = async {
                post(&http, "getupdates")
                    .await
                    .reply(status, json!({"ret":-1,"errcode":-14}))
                    .await;
                while !channel.status().contains("paused") {
                    tokio::task::yield_now().await;
                }
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(2)).await;
                tokio::time::resume();
                assert!(channel.status().contains("paused"));
                assert!(futures::poll!(Box::pin(http.accept())).is_pending());
                stop.cancel();
            };
            let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
            result.unwrap();
        })
        .await;
    }
}

#[tokio::test]
async fn voice_transcripts_inline_quotes_and_lossless_bidirectional_ids() {
    let scenario = async {
        let http = Http::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let channel = weixin::build(config(&http), state::open(dir.path()).await.unwrap()).unwrap();
        let (tx, mut rx) = mpsc::channel::<acpclaw::types::InboundMessage>(10);
        let stop = CancellationToken::new();
        let server = async {
            let request = post(&http, "getupdates").await;
            let id = u64::MAX - 1;
            let sent = channel.send_chunk(reply());
            let respond = async {
                post(&http, "sendmessage")
                    .await
                    .reply(200, json!({"message_id":id}))
                    .await;
            };
            let (result, ()) = tokio::join!(sent, respond);
            result.unwrap();
            let voice = |text: &str| json!({"type":3,"voice_item":{"text":text,"media":{"encrypt_query_param":"test"}}});
            let quoted = |reference: serde_json::Value| json!({"type":1,"text_item":{"text":"/stop"},"ref_msg":reference});
            let msg = |peer: &str, n: u64, item: serde_json::Value| json!({"from_user_id":peer,"message_id":n,"item_list":[item]});
            request.reply(200,json!({"ret":0,"msgs":[
                msg("peer",id-1,voice("/new")),
                msg("peer",2,voice(" ")),
                msg("peer",3,quoted(json!({"message_item":{"type":1,"text_item":{"text":"hello"}}}))),
                msg("peer",4,quoted(json!({"message_item":{"type":2,"image_item":{"file_name":"chart.png"}}}))),
                msg("peer",5,quoted(json!({"svr_id":id-1}))),
                msg("peer",6,quoted(json!({"svr_id":id}))),
                msg("else",7,quoted(json!({"svr_id":id}))),
                msg("peer",8,quoted(json!({"svr_id":id-2})))
            ]})).await;
            let transcribed = rx.recv().await.unwrap();
            assert_eq!(transcribed.text, "[语音转文字] /new");
            assert!(transcribed.attachments.is_empty());
            assert_eq!(transcribed.msg_id, (id - 1).to_string());
            let voice_only = rx.recv().await.unwrap();
            assert_eq!(voice_only.attachments.len(), 1);
            assert!(voice_only.text.is_empty());
            for quote in [
                "[引用: hello]",
                "[引用图片: chart.png]",
                "[引用: [语音转文字] /new]",
                "[引用: reply]",
                "[引用消息内容未缓存]",
                "[引用消息内容未缓存]",
            ] {
                let m = rx.recv().await.unwrap();
                assert_eq!(m.text, "/stop");
                assert_eq!(m.quote.as_deref(), Some(quote));
                assert!(m.attachments.is_empty());
            }
            stop.cancel();
        };
        let ((), result) = tokio::join!(server, channel.run(tx, stop.clone()));
        result.unwrap();
    };
    bounded(scenario).await;
}
