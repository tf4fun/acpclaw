mod support;

use acpclaw::{
    channels::{Channel, qqbot},
    config::{QqbotConfig, QqbotMarkdownMode},
    types::{ChannelKind, ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext},
};
use async_tungstenite::{
    WebSocketStream,
    tokio::{TokioAdapter, accept_async},
    tungstenite::{Message, protocol::CloseFrame},
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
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
            // Missing a required ID must never fall back to a different chat type.
            for (event, author, group) in [
                (
                    "C2C_MESSAGE_CREATE",
                    json!({"member_openid":"member"}),
                    json!("group"),
                ),
                (
                    "GROUP_AT_MESSAGE_CREATE",
                    json!({"user_openid":"user"}),
                    json!("group"),
                ),
                (
                    "GROUP_AT_MESSAGE_CREATE",
                    json!({"member_openid":"member"}),
                    Value::Null,
                ),
            ] {
                send(
                    &mut socket,
                    json!({"op":0,"t":event,"d":{"id":"invalid",
                    "author":author,"group_openid":group,"content":"not a valid target"}}),
                )
                .await;
            }
            send(
                &mut socket,
                json!({"op":0,"s":41,"t":"C2C_MESSAGE_CREATE",
                "d":{"id":"dm","author":{"user_openid":"user","member_openid":"other"},
                    "group_openid":"group","content":"<@!123> hi"}}),
            )
            .await;
            let group = json!({"id":"at","author":{"member_openid":"member","user_openid":"other"},
                "group_openid":"group","content":"  <@!123>  hi @friend"});
            send(
                &mut socket,
                json!({"op":0,"s":42,"t":"GROUP_AT_MESSAGE_CREATE","d":group}),
            )
            .await;
            for (kind, chat, peer, id, text, path) in [
                (
                    ChatType::Dm,
                    "user",
                    "user",
                    "dm",
                    "<@!123> hi",
                    "users/user",
                ),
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

async fn close_ready_session(socket: &mut Socket, code: Option<u16>) {
    send(
        socket,
        json!({"op":0,"s":42,"t":"READY","d":{"session_id":"sess"}}),
    )
    .await;
    socket
        .send(Message::Close(code.map(|code| CloseFrame {
            code: code.into(),
            reason: "".into(),
        })))
        .await
        .unwrap();
}

#[tokio::test]
async fn unlisted_qq_group_senders_cannot_populate_the_quote_cache() {
    bounded(async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = qqbot::build_with_endpoints(
            QqbotConfig {
                enabled: true,
                app_id: Some("app".into()),
                client_secret: Some("secret".into()),
                allow_from: Some(vec!["owner".into()]),
                ..Default::default()
            },
            &format!("{}/app/getAppAccessToken", http.url),
            &http.url,
        )
        .unwrap();
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<InboundMessage>(4);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            let mut socket = hello(&http, &ws, false).await;
            for (peer, ext) in [("other", "msg_idx=1"), ("owner", "ref_msg_idx=1")] {
                send(
                    &mut socket,
                    json!({"op":0,"t":"GROUP_AT_MESSAGE_CREATE","d":{
                        "id":peer,"group_openid":"g","author":{"member_openid":peer},
                        "content":"<@!123> hello","message_scene":{"ext":[ext]}
                    }}),
                )
                .await;
            }
            let m = rx.recv().await.unwrap();
            assert_eq!(m.peer_id, "owner");
            assert_eq!(m.quote.as_deref(), Some("[引用消息内容未缓存]"));
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn qq_gateway_status_tracks_reconnect_and_recovery() {
    bounded(async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let stop = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            http.expect("GET /gateway")
                .await
                .reply(503, json!({}))
                .await;
            let mut socket = hello(&http, &ws, false).await;
            assert!(
                channel.status().contains("reconnect"),
                "{}",
                channel.status()
            );
            send(
                &mut socket,
                json!({"op":0,"t":"READY","s":42,"d":{"session_id":"sess"}}),
            )
            .await;
            send(&mut socket, json!({"op":1})).await;
            assert_eq!(read(&mut socket).await, json!({"op":1,"d":42}));
            assert_eq!(channel.status(), "running");
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn malformed_qq_attachment_still_prevents_command_dispatch() {
    bounded(async{
        let http=Http::bind().await;
        let ws=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel=build(&http);
        let stop=CancellationToken::new();
        let (tx,mut rx)=mpsc::channel::<InboundMessage>(1);
        let server=async{
            token(&http,"cached",json!(7200)).await;
            let mut socket=hello(&http,&ws,false).await;
            send(&mut socket,json!({"op":0,"t":"C2C_MESSAGE_CREATE","d":{
                "id":"m1","author":{"user_openid":"user"},"content":"/stop","attachments":[{},{"url":"missing"}]
            }})).await;
            let m=rx.recv().await.unwrap();
            assert_eq!(m.text,"/stop");
            assert_eq!(m.attachments.len(),2);
            let dir=tempfile::tempdir().unwrap();
            for a in &m.attachments { assert!(a.save(dir.path()).await.is_err()); }
            stop.cancel();
        };
        let (result,())=tokio::join!(channel.run(tx,stop.clone()),server);
        result.unwrap();
    }).await;
}

#[tokio::test]
async fn gateway_close_codes_choose_identify_or_resume() {
    bounded(async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let stop = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            let mut socket = hello(&http, &ws, false).await;
            for (code, resume) in [
                (Some(4006), false),
                (Some(4007), false),
                (Some(4008), true),
                (Some(4009), true),
                (Some(4900), false),
                (Some(4913), false),
                (None, true),
            ] {
                close_ready_session(&mut socket, code).await;
                socket = hello(&http, &ws, resume).await;
                // Heartbeats must not carry a discarded sequence number.
                send(&mut socket, json!({"op":1})).await;
                let seq = resume.then_some(42);
                assert_eq!(read(&mut socket).await, json!({"op":1,"d":seq}));
            }
            stop.cancel();
        };
        let (result, ()) = tokio::join!(channel.run(tx, stop.clone()), server);
        result.unwrap();
    })
    .await;
}

#[tokio::test]
async fn non_retryable_gateway_close_keeps_channel_alive_until_shutdown() {
    bounded(async {
        let log = tempfile::NamedTempFile::new().unwrap();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(log.reopen().unwrap())
                .finish(),
        );
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let stop = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let run = channel.run(tx, stop.clone());
        tokio::pin!(run);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            let mut socket = hello(&http, &ws, false).await;
            close_ready_session(&mut socket, Some(4915)).await;
            while !channel.status().contains("suspended") {
                tokio::task::yield_now().await;
            }
            // Advance past the normal first reconnect after the close code was handled.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(2)).await;
            tokio::time::resume();
            assert!(channel.status().contains("suspended"));
            assert!(futures::poll!(Box::pin(http.accept())).is_pending());
        };
        tokio::select! {
            result = &mut run => panic!("channel exited before shutdown: {result:?}"),
            () = server => {}
        }
        stop.cancel();
        run.await.unwrap();
        let log = std::fs::read_to_string(log.path()).unwrap();
        assert!(log.contains("ERROR") && log.contains("code=4915"), "{log}");
        assert!(log.contains("Resume") && log.contains("Identify"), "{log}");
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
            assert_eq!(req.body,json!({"msg_type":6,"msg_id":"in","msg_seq":1,"input_notify":{"input_type":1,"input_second":60}}));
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

#[tokio::test]
async fn documented_quote_elements_and_indices_are_chat_scoped() {
    let scenario = async {
        let http = Http::bind().await;
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let channel = build(&http);
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<acpclaw::types::InboundMessage>(10);
        let server = async {
            token(&http, "cached", json!(7200)).await;
            let mut socket = hello(&http, &ws, false).await;
            let dm = |id: &str, ext: &str| {
                json!({"op":0,"s":1,"t":"C2C_MESSAGE_CREATE","d":{
                "id":id,"author":{"user_openid":"user"},"content":"hello","message_type":103,
                "message_scene":{"ext":[ext]}}})
            };
            let mut first = dm("1", "msg_idx=a==");
            first["d"]["message_type"] = 0.into();
            send(&mut socket, first).await;
            let m = rx.recv().await.unwrap();
            assert!(m.quote.is_none());
            let outgoing = channel.send_chunk(OutboundMessage {
                chat: m.chat,
                text: "sent".into(),
                reply_context: ReplyContext::Proactive,
            });
            let confirm = async {
                http.expect("POST /v2/users/user/messages")
                    .await
                    .reply(200, json!({"ext_info":{"ref_idx":"b=="}}))
                    .await;
            };
            let (result, ()) = tokio::join!(outgoing, confirm);
            result.unwrap();
            send(&mut socket, dm("2", "ref_msg_idx=a==")).await;
            send(&mut socket, dm("3", "ref_msg_idx=b==")).await;
            let mut inline = dm("4", "ref_msg_idx=q==");
            inline["d"]["msg_elements"] = json!([{"msg_idx":"q==","content":"/approve FAKE"}]);
            send(&mut socket, inline).await;
            for expected in ["[引用: hello]", "[引用: sent]", "[引用: /approve FAKE]"] {
                let m = rx.recv().await.unwrap();
                assert_eq!(m.quote.as_deref(), Some(expected));
                assert_eq!(m.text, "hello");
            }
            for (id, elements, expected) in [
                ("g1", json!([]), "[引用消息内容未缓存]"),
                (
                    "g2",
                    json!([{"attachments":[{"filename":"p.png","content_type":"image/png"}]}]),
                    "[引用图片: p.png]",
                ),
            ] {
                send(&mut socket,json!({"op":0,"s":3,"t":"GROUP_AT_MESSAGE_CREATE","d":{
                    "id":id,"group_openid":"user","author":{"member_openid":"member"},
                    "content":" ","message_type":103,"msg_elements":elements,"message_scene":{"ext":["ref_msg_idx=a=="]}
                }})).await;
                let m = rx.recv().await.unwrap();
                assert!(m.text.trim().is_empty());
                assert_eq!(m.quote.as_deref(), Some(expected));
            }
            stop.cancel();
        };
        let ((), result) = tokio::join!(server, channel.run(tx, stop.clone()));
        result.unwrap();
    };
    bounded(scenario).await;
}

#[tokio::test]
async fn native_proactive_message_is_not_resent_when_delivery_is_uncertain() {
    bounded(async {
        for status in [None, Some(503), Some(408), Some(429)] {
            let http = Http::bind().await;
            let channel = build_mode(&http, QqbotMarkdownMode::Native);
            let message = OutboundMessage {
                chat: ChatKey {
                    channel: ChannelKind::Qqbot,
                    chat_type: ChatType::Dm,
                    chat_id: "peer".into(),
                },
                text: "**once**".into(),
                reply_context: ReplyContext::Proactive,
            };
            let complete=CancellationToken::new();
            let server = async {
                token(&http, "cached", json!(7200)).await;
                let request = http.expect("POST /v2/users/peer/messages").await;
                assert_eq!(request.body["msg_type"], 2);
                assert!(request.body.get("msg_id").is_none());
                if let Some(status) = status {
                    request.reply(status, json!({"code":500})).await
                } else {
                    drop(request);
                }
                tokio::select! {
                    biased;
                    retry=http.accept()=>panic!("unexpected duplicate after {status:?}: {}",retry.body),
                    _=complete.cancelled()=>{}
                }
            };
            let send=async{
                let result=channel.send(message).await;
                complete.cancel();
                result
            };
            let (result, ()) = tokio::join!(send, server);
            assert!(result.is_err());
        }
    })
    .await;
}
