mod support;

use acpclaw::{
    channels::{Channel, qqbot},
    config::{QqbotConfig, QqbotMarkdownMode},
    types::{ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext},
};
use async_tungstenite::{
    WebSocketStream,
    tokio::{TokioAdapter, accept_async},
    tungstenite::Message,
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::Arc;
use support::{Http, bounded};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

type Socket = WebSocketStream<TokioAdapter<TcpStream>>;

fn build(http: &Http) -> Arc<dyn Channel> {
    build_mode(http, Default::default())
}

fn build_mode(http: &Http, markdown_mode: QqbotMarkdownMode) -> Arc<dyn Channel> {
    qqbot::build_with_endpoints(
        QqbotConfig {
            markdown_mode,
            enabled: true,
            app_id: Some("app".into()),
            client_secret: Some("secret".into()),
            ..Default::default()
        },
        &format!("{}/app/getAppAccessToken", http.url),
        &http.url,
    )
    .unwrap()
}

#[tokio::test]
async fn markdown_modes_and_single_plain_fallback() {
    use QqbotMarkdownMode::*;
    bounded(async {
        for (mode, status, code) in [
            (Default::default(), 200, 0),
            (Raw, 200, 0),
            (Native, 200, 0),
            (Native, 403, 0),
            (Native, 200, 40001),
        ] {
            let http = Http::bind().await;
            let channel = build_mode(&http, mode);
            let message = OutboundMessage {
                chat: ChatKey {channel:ChannelKind::Qqbot, chat_type:ChatType::Dm, chat_id:"peer".into()},
                text: "**hello**".into(),
                reply_context: ReplyContext::Qqbot {msg_id:"in".into(),msg_seq:3},
            };
            let server = async {
                token(&http, "cached", json!(7200)).await;
                let path = "POST /v2/users/peer/messages";
                let plain = json!({"msg_type":0,"content":"hello","msg_id":"in","msg_seq":3});
                let req = http.expect(path).await;
                match mode {
                    Strip => assert_eq!(req.body, plain),
                    Raw => assert_eq!(req.body, json!({"msg_type":0,"content":"**hello**","msg_id":"in","msg_seq":3})),
                    Native => assert_eq!(req.body, json!({"msg_type":2,"markdown":{"content":"**hello**"},"msg_id":"in","msg_seq":3})),
                }
                req.reply(status,json!({"code":code})).await;
                if status != 200 || code != 0 {
                    let retry = http.expect(path).await;
                    assert_eq!(retry.body, plain);
                    retry.reply(200,json!({})).await;
                }
            };
            let (result, ()) = tokio::join!(channel.send(message), server);
            result.unwrap();
        }
    }).await;
}

async fn token(http: &Http, value: &str, expiry: Value) {
    let req = http.expect("POST /app/getAppAccessToken").await;
    assert_eq!(req.body, json!({"appId":"app","clientSecret":"secret"}));
    req.reply(200, json!({"access_token":value,"expires_in":expiry}))
        .await;
}

async fn send(ws: &mut Socket, frame: Value) {
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
}

async fn read(ws: &mut Socket) -> Value {
    let frame = ws.next().await.unwrap().unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

async fn hello(http: &Http, ws: &TcpListener, resume: bool) -> Socket {
    let discovery = http.expect("GET /gateway").await;
    assert_eq!(discovery.headers["authorization"], "QQBot cached");
    discovery
        .reply(
            200,
            json!({"url":format!("ws://{}/gateway",ws.local_addr().unwrap())}),
        )
        .await;
    let mut socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
    send(&mut socket, json!({"op":10,"d":{"heartbeat_interval":150}})).await;
    let frame = read(&mut socket).await;
    if resume {
        assert_eq!(
            frame,
            json!({"op":6,"d":{"token":"QQBot cached","session_id":"sess","seq":42}})
        );
    } else {
        assert_eq!(
            frame,
            json!({"op":2,"d":{"token":"QQBot cached","intents":33554432,
            "shard":[0,1],"properties":{"$os":"linux","$browser":"acpclaw","$device":"acpclaw"}}})
        );
    }
    socket
}

#[tokio::test]
async fn attachment_only_and_rich_media() {
    use acpclaw::media;
    let scenario = async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let dir = tempfile::tempdir().unwrap();
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<InboundMessage>(4);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            let mut socket = hello(&http, &ws, false).await;
            for (event, target, name, kind) in [
                ("C2C_MESSAGE_CREATE", "users/user", "photo.PNG", 1),
                ("GROUP_AT_MESSAGE_CREATE", "groups/group", "data.txt", 4),
            ] {
                send(
                    &mut socket,
                    json!({"op":0,"t":event,"d":{
                        "id":"m1","author":{"user_openid":"user","member_openid":"member"},
                        "group_openid":"group","content":if kind==4 {"<@!123>"} else {""},
                        "attachments":[{"filename":name,"content_type":"application/octet-stream",
                            "url":format!("{}/attachment",http.url)}]
                    }}),
                )
                .await;
                let message = rx.recv().await.unwrap();
                assert!(message.text.is_empty());
                let attachment = &message.attachments[0];
                assert_eq!(attachment.filename, name);
                assert_eq!(
                    attachment.content_type.as_deref(),
                    Some("application/octet-stream")
                );
                let download = async {
                    let req = http.expect("GET /attachment").await;
                    assert!(!req.headers.contains_key("authorization"));
                    req.raw(200, "Content-Type: application/octet-stream", b"file")
                        .await;
                };
                let (saved, ()) = tokio::join!(attachment.save(dir.path()), download);
                let path = saved.unwrap();
                assert_eq!(path.parent().unwrap(), dir.path().join(".inbox"));
                assert_eq!(std::fs::read(&path).unwrap(), b"file");
                let (_, mut paths) =
                    media::extract(&format!("MEDIA:{}", path.display()), dir.path());
                let upload = async {
                    let req = http.expect(&format!("POST /v2/{target}/files")).await;
                    assert_eq!(req.headers["authorization"], "QQBot cached");
                    let mut expected =
                        json!({"file_type":kind,"file_data":"ZmlsZQ==","srv_send_msg":false});
                    if kind == 4 {
                        expected["file_name"] = json!(path.file_name().unwrap().to_str().unwrap());
                    }
                    assert_eq!(req.body, expected);
                    let info = json!({"file_info":"uploaded"});
                    req.reply(
                        200,
                        if kind == 4 {
                            json!({"data":info})
                        } else {
                            info
                        },
                    )
                    .await;
                    let req = http.expect(&format!("POST /v2/{target}/messages")).await;
                    assert_eq!(req.headers["authorization"], "QQBot cached");
                    assert_eq!(
                        req.body,
                        json!({"msg_id":"m1","msg_seq":1,"msg_type":7,"media":{"file_info":"uploaded"}})
                    );
                    req.reply(200, json!({"id":"sent"})).await;
                };
                let (result, ()) = tokio::join!(
                    channel.send_media(
                        message.chat,
                        message.reply_context.unwrap(),
                        paths.pop().unwrap()
                    ),
                    upload
                );
                result.unwrap();
            }
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    };
    bounded(scenario).await;
}

#[tokio::test]
async fn gateway_dispatch_rest_heartbeat_and_resume() {
    bounded(async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<InboundMessage>(4);
        let server = async {
            token(&http, "cached", json!("7200")).await;
            let mut socket = hello(&http, &ws, false).await;
            send(
                &mut socket,
                json!({"op":0,"s":40,"t":"READY","d":{"session_id":"sess"}}),
            )
            .await;
            send(
                &mut socket,
                json!({"op":0,"s":41,"t":"C2C_MESSAGE_CREATE",
                "d":{"id":"dm","author":{"user_openid":"user"},"content":"hi"}}),
            )
            .await;
            let group = json!({"id":"at","author":{"member_openid":"member"},
                "group_openid":"group","content":"  <@!123>  hi @friend"});
            send(
                &mut socket,
                json!({"op":0,"s":42,"t":"GROUP_AT_MESSAGE_CREATE","d":group}),
            )
            .await;
            for (kind, chat, peer, id, text, path) in [
                (ChatType::Dm, "user", "user", "dm", "hi", "users/user"),
                (
                    ChatType::Group,
                    "group",
                    "member",
                    "at",
                    "hi @friend",
                    "groups/group",
                ),
            ] {
                let msg = rx.recv().await.unwrap();
                assert_eq!(msg.chat.chat_type, kind);
                assert_eq!(msg.chat.channel, ChannelKind::Qqbot);
                assert_eq!(msg.chat.chat_id, chat);
                assert_eq!(msg.peer_id, peer);
                assert_eq!(msg.text, text);
                assert_eq!(msg.msg_id, id);
                let ReplyContext::Qqbot { msg_id, msg_seq } = msg.reply_context.unwrap() else {
                    panic!()
                };
                assert_eq!(msg_id, id);
                assert_eq!(msg_seq, 1);
                for seq in 1..=2 {
                    let reply = OutboundMessage {
                        chat: msg.chat.clone(),
                        text: format!("part {seq}"),
                        reply_context: ReplyContext::Qqbot {
                            msg_id: msg_id.clone(),
                            msg_seq: seq,
                        },
                    };
                    let rest = async {
                        let req = http.expect(&format!("POST /v2/{path}/messages")).await;
                        assert_eq!(req.headers["authorization"], "QQBot cached");
                        let expected = json!({"msg_id":id,"msg_seq":seq,"msg_type":0,
                            "content":format!("part {seq}")});
                        assert_eq!(req.body, expected);
                        req.reply(200, json!({"id":"out"})).await;
                    };
                    let (result, ()) = tokio::join!(channel.send(reply), rest);
                    result.unwrap();
                }
            }
            assert_eq!(read(&mut socket).await, json!({"op":1,"d":42}));
            send(&mut socket, json!({"op":11})).await;
            assert_eq!(read(&mut socket).await, json!({"op":1,"d":42}));
            // Keep the socket open and withhold ACK. A broken timer hangs here.
            let mut resumed = hello(&http, &ws, true).await;
            send(&mut resumed, json!({"op":0,"t":"RESUMED","s":42})).await;
            send(&mut resumed, json!({"op":7})).await;
            let mut invalid = hello(&http, &ws, true).await;
            send(&mut invalid, json!({"op":9})).await;
            let _fresh = hello(&http, &ws, false).await;
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn typing_only_for_dm_start_and_proactive_has_no_reply_id() {
    bounded(async {
        let http = Http::bind().await;
        let channel = build(&http);
        let client = async {
            let mut chat = ChatKey {channel:ChannelKind::Qqbot,chat_type:ChatType::Group,chat_id:"a/b".into()};
            let context = ReplyContext::Qqbot { msg_id:"in".into(),msg_seq:1 };
            channel.send_typing(&chat, Some(&context),true).await;
            chat.chat_type = ChatType::Dm;
            channel.send_typing(&chat,None,true).await;
            channel.send_typing(&chat,Some(&context),false).await;
            channel.send_typing(&chat,Some(&context),true).await;
            channel.send(OutboundMessage{chat,text:"scheduled".into(),reply_context:ReplyContext::Proactive}).await.unwrap();
        };
        let server = async {
            token(&http,"cached",json!(7200)).await;
            let path = "POST /v2/users/a%2Fb/messages";
            let req = http.expect(path).await;
            assert_eq!(req.headers["authorization"],"QQBot cached");
            assert_eq!(req.body,json!({"msg_type":6,"msg_id":"in","input_notify":{"input_type":1,"input_second":60}}));
            req.reply(500,json!({"code":1})).await;
            let req = http.expect(path).await;
            assert_eq!(req.body,json!({"msg_type":0,"content":"scheduled"}));
            req.reply(200,json!({})).await;
        };
        tokio::join!(client,server);
    }).await;
}

#[tokio::test]
async fn short_ttl_and_revoked_token_refresh() {
    bounded(async {
        let http = Http::bind().await;
        let channel = build(&http);
        let client = async {
            for seq in 1..=3 {
                channel
                    .send(OutboundMessage {
                        chat: ChatKey {
                            channel: ChannelKind::Qqbot,
                            chat_type: ChatType::Dm,
                            chat_id: "peer".into(),
                        },
                        text: "hello".into(),
                        reply_context: ReplyContext::Qqbot {
                            msg_id: "id".into(),
                            msg_seq: seq,
                        },
                    })
                    .await
                    .unwrap();
            }
        };
        let server = async {
            for (key, ttl, seq, status) in [
                ("short", 60, 1, 200),
                ("revoked", 7200, 2, 401),
                ("fresh", 7200, 2, 200),
                ("fresh", 0, 3, 200),
            ] {
                if ttl > 0 {
                    token(&http, key, json!(ttl)).await;
                }
                let req = http.expect("POST /v2/users/peer/messages").await;
                assert_eq!(req.headers["authorization"], format!("QQBot {key}"));
                assert_eq!(req.body["msg_seq"], seq);
                req.reply(status, json!({})).await;
            }
        };
        tokio::join!(client, server);
    })
    .await;
}
