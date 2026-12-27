use super::*;
use serde_json::{Value, json};
use std::os::unix::fs::{PermissionsExt, symlink};
use tokio::io::AsyncWriteExt;

fn config(s: &Scenario, scope: SessionScope, owners: &[&str]) -> Config {
    let mut cfg: Config = toml::from_str(
        r#"
    default_agent="test-agent"
    [[agents]]
    name="test-agent"
    command=["true"]
    home_dir="."
    tools=true
    [channels.qqbot]
    enabled=true
    app_id="mock"
    client_secret="mock"
    "#,
    )
    .unwrap();
    cfg.agents[0] = s.agent.clone();
    cfg.agents[0].tools = true;
    cfg.agents[0].session_scope = scope;
    cfg.channels.qqbot.allow_from = Some(owners.iter().map(|o| o.to_string()).collect());
    cfg.state_dir = s.state_dir.clone();
    cfg
}

async fn start(
    s: &Scenario,
    cfg: Config,
) -> (Arc<dyn WorkerPool>, Arc<CapturingChannel>, RouterHandle) {
    cfg.validate().unwrap();
    let state = state::open(&s.state_dir).await.unwrap();
    let pool = acpclaw::acp::start_configured(&cfg, state, env!("CARGO_BIN_EXE_acpclaw").into())
        .await
        .unwrap();
    let channel = CapturingChannel::new();
    let router = router::build(Arc::new(cfg), pool.clone(), vec![channel.clone()]).unwrap();
    let (tx, rx) = mpsc::channel(64);
    let token = CancellationToken::new();
    let handle = tokio::spawn(router.run(rx, token.clone()));
    (pool, channel, (tx, token, handle))
}

fn create(kind: &str, text: &str, when: Value) -> Value {
    json!({"name":"schedule","arguments":{"action":"create","kind":kind,"text":text,"when":when}})
}

fn tokens(s: &Scenario) -> Vec<String> {
    read_log(&s.log)
        .lines()
        .filter_map(|line| {
            let v = serde_json::from_str::<Value>(line.strip_prefix("RECV ")?).ok()?;
            Some(
                v["params"]["mcpServers"][0]["env"]
                    .as_array()?
                    .iter()
                    .find(|kv| kv["name"] == "ACPCLAW_MCP_TOKEN")?["value"]
                    .as_str()?
                    .into(),
            )
        })
        .collect()
}

async fn rpc(s: &Scenario, token: &str, method: &str, params: Value) -> Value {
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_acpclaw"))
        .arg("mcp")
        .env("ACPCLAW_MCP_SOCKET", s.state_dir.join("mcp.sock"))
        .env("ACPCLAW_MCP_TOKEN", token)
        .kill_on_drop(true)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let request = json!({"jsonrpc":"2.0","id":"test","method":method,"params":params});
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let output = tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test]
async fn stdio_create_confirm_scope_generation_and_restart() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let cfg = || config(&s, SessionScope::PerChat, &["peer-1", "peer-2"]);
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg()).await;
    let path = s.state_dir.join("mcp.sock");
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let call = create("message", "明天开会", json!({"after_secs":3600}));
    tx.send(inbound("1", &format!("mcp {call}"))).await.unwrap();
    wait_captured(&ch, "mcp-success").await;
    let messages = ch.texts();
    assert!(
        messages[0].contains("明天开会")
            && messages[0].contains("/cancel 1")
            && messages[0].contains("Asia/Shanghai")
    );
    let token = tokens(&s)[0].clone();
    assert!(rpc(&s, "wrong", "ping", json!({})).await["error"].is_object());
    assert!(rpc(&s, &token, "ping", json!({})).await["result"].is_object());
    assert_eq!(
        rpc(&s, &token, "tools/call", call).await["result"]["isError"],
        true
    );
    let mut other = inbound(
        "2",
        r#"mcp {"name":"schedule","arguments":{"action":"cancel","id":1}}"#,
    );
    other.peer_id = "peer-2".into();
    other.chat = chat_key("peer-2");
    tx.send(other).await.unwrap();
    wait_captured(&ch, "mcp-denied").await;
    tx.send(inbound("3", "/new")).await.unwrap();
    wait_captured(&ch, "new session started").await;
    assert!(rpc(&s, &token, "ping", json!({})).await["error"].is_object());
    let replacement = tokens(&s).pop().unwrap();
    tx.send(inbound("4", "crash")).await.unwrap();
    wait_captured(&ch, "error:").await;
    tx.send(inbound(
        "5",
        r#"mcp {"name":"schedule","arguments":{"action":"list"}}"#,
    ))
    .await
    .unwrap();
    wait_log_contains(&s.log, "\"session/load\"").await;
    wait_log_count(&s.log, "MCP-RESPONSE", 3).await;
    assert!(rpc(&s, &replacement, "ping", json!({})).await["error"].is_object());
    assert!(
        read_log(&s.log)
            .lines()
            .filter(|l| l.starts_with("MCP-RESPONSE"))
            .next_back()
            .unwrap()
            .contains("明天开会")
    );
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
    assert!(!path.exists());

    let (pool, ch, (tx, stop, handle)) = start(&s, cfg()).await;
    tx.send(inbound("6", "/reminders")).await.unwrap();
    wait_captured(&ch, "明天开会").await;
    tx.send(inbound("7", "/cancel 1")).await.unwrap();
    wait_captured(&ch, "已取消").await;
    tx.send(inbound("8", "/reminders")).await.unwrap();
    wait_captured(&ch, "暂无").await;
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn writes_refuse_ambiguous_owners_untrusted_chats_schedules_and_target_injection() {
    let call = create("message", "no", json!({"after_secs":3600}));
    for (scope, owners, case) in [
        (SessionScope::Shared, vec!["peer-1", "peer-2"], "shared"),
        (SessionScope::PerChat, vec!["*"], "wildcard"),
        (SessionScope::PerChat, vec!["peer-1"], "group"),
        (SessionScope::PerChat, vec!["peer-1"], "injection"),
        (SessionScope::PerChat, vec!["peer-1"], "schedule"),
    ] {
        let s = scenario_with(&[], None, PermissionMode::AutoApprove);
        let mut cfg = config(&s, scope, &owners);
        let mut params = call.clone();
        if case == "injection" {
            params["arguments"]["chat_id"] = "other".into();
        }
        let mut msg = inbound("1", &format!("mcp {params}"));
        if case == "group" {
            msg.chat.chat_type = ChatType::Group;
        }
        if case == "schedule" {
            let mut job = unattended_job("mock", "");
            job.prompt = msg.text.clone();
            cfg.schedules.push(job);
        }
        let (pool, ch, (tx, stop, handle)) = start(&s, cfg).await;
        if case != "schedule" {
            tx.send(msg).await.unwrap();
        }
        wait_captured(&ch, "mcp-denied").await;
        assert!(!s.state_dir.join("reminders.json").exists(), "{case}");
        finish_router(stop, handle).await;
        pool.shutdown().await.unwrap();
    }
}

async fn forward_after_error(oversized: bool) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.sock");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_acpclaw"))
        .arg("mcp")
        .env("ACPCLAW_MCP_SOCKET", &path)
        .env("ACPCLAW_MCP_TOKEN", "temporary")
        .kill_on_drop(true)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let ping = json!({"jsonrpc":"2.0","id":2,"method":"ping"});
    let request = if oversized {
        json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":"x".repeat(160*1024)})
    } else {
        json!({"jsonrpc":"2.0","id":"first","method":"ping"})
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let line = output
            .next_line()
            .await
            .unwrap()
            .expect("stdio process exited on one bad request");
        let response: Value = serde_json::from_str(&line).unwrap();
        assert!(response["error"]["code"].is_number(), "{response}");
        assert_eq!(response["jsonrpc"], "2.0");
        if !oversized {
            assert_eq!(response["id"], "first");
        }
        assert!(!line.contains("temporary"));
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        input
            .write_all(format!("{ping}\n").as_bytes())
            .await
            .unwrap();
        drop(input);
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut body = String::new();
        socket.read_to_string(&mut body).await.unwrap();
        assert_eq!(body, format!("temporary\n{ping}\n"));
        let ok = json!({"jsonrpc":"2.0","id":2,"result":{}});
        socket
            .write_all(format!("{ok}\n").as_bytes())
            .await
            .unwrap();
        drop(socket);
        assert_eq!(output.next_line().await.unwrap().unwrap(), ok.to_string());
        assert!(child.wait().await.unwrap().success());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stdio_survives_an_oversized_request_and_discards_the_whole_line() {
    forward_after_error(true).await;
}

#[tokio::test]
async fn stdio_survives_a_missing_socket_then_forwards_again() {
    forward_after_error(false).await;
}

#[tokio::test]
async fn send_file_caption_limits_are_described_and_reported() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(s.home.join("report.txt"), "report").unwrap();
    let (pool, ch, (tx, stop, handle)) =
        start(&s, config(&s, SessionScope::Shared, &["peer-1"])).await;
    let params =
        json!({"name":"send_file","arguments":{"path":"report.txt","caption":"bad\ncaption"}});
    tx.send(inbound("1", &format!("mcp {params}")))
        .await
        .unwrap();
    wait_captured(&ch, "mcp-denied").await;
    let list = rpc(&s, &tokens(&s)[0], "tools/list", json!({})).await;
    for message in [read_log(&s.log), list.to_string()] {
        assert!(
            message.contains("single line")
                && message.contains("512")
                && message.contains("caption"),
            "{message}"
        );
    }
    assert_eq!(ch.texts(), ["mcp-denied"]);
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn send_file_validates_workspace_and_shares_reply_sequence() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    fs::write(s.home.join("report.txt"), "report").unwrap();
    symlink(s.home.join("report.txt"), s.home.join("link")).unwrap();
    let (pool, ch, (tx, stop, handle)) =
        start(&s, config(&s, SessionScope::Shared, &["peer-1"])).await;
    for (i, path) in ["../private", "link", "report.txt"].iter().enumerate() {
        let params = json!({"name":"send_file","arguments":{"path":path,"caption":"report!"}});
        tx.send(inbound(&i.to_string(), &format!("mcp {params}")))
            .await
            .unwrap();
        wait_log_count(&s.log, "MCP-RESPONSE ", i + 1).await;
    }
    wait_captured(&ch, "mcp-success").await;
    let messages = ch.texts();
    assert_eq!(messages.len(), 5, "{messages:?}");
    assert_eq!(&messages[..3], ["mcp-denied", "mcp-denied", "report!"]);
    assert!(messages[3].contains("report.txt"));
    for (i, message) in ch.sent.lock().unwrap()[2..].iter().enumerate() {
        assert!(
            matches!(&message.reply_context,ReplyContext::Qqbot{msg_id,msg_seq} if msg_id=="2" && *msg_seq as usize==i+1)
        );
        assert_eq!(message.chat, chat_key("peer-1"));
    }
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn message_and_prompt_share_store_claim_and_silent_delivery() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, ch, (tx, stop, handle)) =
        start(&s, config(&s, SessionScope::PerChat, &["peer-1"])).await;
    for (n, (kind, text)) in [
        ("message", "**raw**"),
        ("prompt", "silent-answer"),
        ("prompt", "brief"),
    ]
    .iter()
    .enumerate()
    {
        let params = create(kind, text, json!({"after_secs":1}));
        tx.send(inbound(&n.to_string(), &format!("mcp {params}")))
            .await
            .unwrap();
        wait_log_count(&s.log, "MCP-RESPONSE ", n + 1).await;
    }
    wait_captured(&ch, "echo:brief").await;
    wait_log_contains(&s.log, "[Scheduled run]").await;
    assert_eq!(
        ch.texts()
            .iter()
            .filter(|t| t.as_str() == "**raw**")
            .count(),
        1
    );
    assert!(!ch.joined().contains("[SILENT]"));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let db: Value =
                serde_json::from_slice(&fs::read(s.state_dir.join("reminders.json")).unwrap())
                    .unwrap();
            if db["items"].as_array().unwrap().is_empty() {
                assert_eq!(db["last"], 3);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn committed_creation_is_confirmed_even_when_the_turn_stops() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let (pool, ch, (tx, stop, handle)) =
        start(&s, config(&s, SessionScope::PerChat, &["peer-1"])).await;
    let (started, resume) = (CancellationToken::new(), CancellationToken::new());
    *ch.confirmation.lock().unwrap() = Some((started.clone(), resume.clone()));
    let call = create("message", "survive", json!({"after_secs":3600}));
    tx.send(inbound("1", &format!("mcp {call}"))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), started.cancelled())
        .await
        .unwrap();
    let worker = worker_of(&pool);
    assert!(worker.cancel(chat_key("peer-1")).await.unwrap());
    wait_log_contains(&s.log, "MCP-RESPONSE").await;
    resume.cancel();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !ch.joined().contains("/cancel 1") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("gateway dropped confirmation after saving the reminder");
    assert!(
        fs::read_to_string(s.state_dir.join("reminders.json"))
            .unwrap()
            .contains("survive")
    );
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn socket_handles_stale_files_and_refuses_oversize_paths() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let mut cfg = config(&s, SessionScope::PerChat, &["peer-1"]);
    cfg.state_dir = s.state_dir.join("x".repeat(104));
    assert!(cfg.validate().unwrap_err().to_string().contains("socket"));
    cfg.state_dir = s.state_dir.clone();
    let store = state::open(&s.state_dir).await.unwrap();
    let path = s.state_dir.join("mcp.sock");
    fs::write(&path, "keep").unwrap();
    assert!(
        acpclaw::acp::start_configured(&cfg, store, env!("CARGO_BIN_EXE_acpclaw").into())
            .await
            .is_err()
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), "keep");
    fs::remove_file(&path).unwrap();
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let (pool, _, (_, stop, handle)) = start(&s, cfg).await;
    fs::remove_file(&path).unwrap();
    fs::write(&path, "replacement").unwrap();
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "replacement");
}

#[tokio::test]
async fn failed_prompt_is_claimed_once_and_not_replayed_on_restart() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let cfg = || config(&s, SessionScope::PerChat, &["peer-1"]);
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg()).await;
    let call = create("prompt", "crash", json!({"after_secs":1}));
    tx.send(inbound("1", &format!("mcp {call}"))).await.unwrap();
    wait_captured(&ch, "/cancel 1").await;
    wait_captured(&ch, "failed").await;
    assert!(ch.joined().contains("/reminders") && !ch.joined().contains("partial-before"));
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
    // Put a due message behind the failed prompt in the same DM.
    // Its delivery proves that the restored store scanned the earlier claim.
    let path = s.state_dir.join("reminders.json");
    let mut snapshot: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let mut next = snapshot["items"][0].clone();
    next["id"] = json!(2);
    next["source"] = json!("barrier");
    next["text"] = json!("restart-barrier");
    next["kind"] = json!("message");
    next["failed"] = json!(false);
    next.as_object_mut().unwrap().remove("reason");
    next.as_object_mut().unwrap().remove("failures");
    snapshot["items"].as_array_mut().unwrap().push(next);
    snapshot["last"] = json!(2);
    fs::write(path, snapshot.to_string()).unwrap();
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg()).await;
    wait_captured(&ch, "restart-barrier").await;
    tx.send(inbound("2", "/reminders")).await.unwrap();
    wait_captured(&ch, "失败").await;
    assert_eq!(read_log(&s.log).matches("CRASHING").count(), 1);
    assert_eq!(ch.texts().len(), 2);
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn default_off_does_not_start_relay_or_advertise_tools() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let mut cfg = config(&s, SessionScope::PerChat, &["peer-1"]);
    cfg.agents[0].tools = false;
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg).await;
    tx.send(inbound(
        "1",
        r#"mcp {"name":"schedule","arguments":{"action":"list"}}"#,
    ))
    .await
    .unwrap();
    wait_captured(&ch, "no-mcp").await;
    assert!(!s.state_dir.join("mcp.sock").exists());
    assert!(tokens(&s).is_empty());
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelling_a_due_tool_task_keeps_it_out_of_the_agent_fifo() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let cfg = config(&s, SessionScope::PerChat, &["peer-1"]);
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg).await;
    let call = create("prompt", "queued-prompt", json!({"after_secs":2}));
    tx.send(inbound("1", &format!("mcp {call}"))).await.unwrap();
    wait_captured(&ch, "mcp-success").await;
    tx.send(inbound("2", "block")).await.unwrap();
    wait_log_contains(&s.log, "\"block\"").await;
    query_until(&tx, &ch, "/status", "waiting: 1").await;
    tx.send(inbound("3", "/cancel 1")).await.unwrap();
    wait_captured(&ch, "已取消提醒 #1").await;
    tx.send(inbound("4", "/stop")).await.unwrap();
    wait_captured(&ch, "cancelled current turn").await;
    tx.send(inbound("5", "next")).await.unwrap();
    wait_captured(&ch, "echo:next").await;
    assert!(
        !read_log(&s.log)
            .lines()
            .any(|line| line.contains("queued-prompt") && line.contains("[Scheduled run]"))
    );
    assert!(!ch.joined().contains("echo:queued-prompt"));
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn forced_restart_expires_mcp_and_reports_another_chats_interrupted_task() {
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let cfg = config(&s, SessionScope::PerChat, &["peer-1", "other"]);
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg).await;
    let call = create("prompt", "block-task", json!({"after_secs":1}));
    tx.send(inbound("1", &format!("mcp {call}"))).await.unwrap();
    wait_captured(&ch, "mcp-success").await;
    wait_log_contains(&s.log, "[Scheduled run]").await;
    let mut msg = inbound("2", "ignore-cancel");
    msg.chat = chat_key("other");
    msg.peer_id = "other".into();
    let mut cancel = inbound("3", "/stop");
    cancel.chat = msg.chat.clone();
    cancel.peer_id = msg.peer_id.clone();
    tx.send(msg).await.unwrap();
    wait_log_contains(&s.log, "ignore-cancel").await;
    let old = tokens(&s);
    assert_eq!(old.len(), 2);
    tx.send(cancel).await.unwrap();
    wait_captured(&ch, "cancelled current turn").await;
    wait_captured(&ch, "/reminders").await;
    assert!(
        ch.sent
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.chat.chat_id == "peer-1"
                && m.text.contains("失败")
                && m.text.contains("/reminders"))
    );
    tx.send(inbound("4", "fresh")).await.unwrap();
    wait_captured(&ch, "echo:fresh").await;
    for token in old {
        assert!(rpc(&s, &token, "ping", json!({})).await["error"].is_object());
    }
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
    assert_eq!(read_log(&s.log).matches("[Scheduled run]").count(), 1);
    let state: Value =
        serde_json::from_slice(&fs::read(s.state_dir.join("reminders.json")).unwrap()).unwrap();
    assert_eq!(state["items"][0]["failed"], true);
}

#[tokio::test]
async fn resume_replaces_mcp_token_and_can_use_the_new_lease() {
    use super::resume::answer;
    let s = scenario_with(&[], None, PermissionMode::AutoApprove);
    let cfg = config(&s, SessionScope::PerChat, &["peer-1"]);
    let (pool, ch, (tx, stop, handle)) = start(&s, cfg).await;
    assert_eq!(answer(&tx, &ch, "first").await, "echo:first");
    assert!(
        answer(&tx, &ch, "/new")
            .await
            .contains("new session started")
    );
    assert!(answer(&tx, &ch, "/resume 1").await.contains("已恢复"));
    let leases = tokens(&s);
    assert_eq!(leases.len(), 3);
    for old in &leases[..2] {
        assert!(rpc(&s, old, "ping", json!({})).await["error"].is_object());
    }
    assert!(rpc(&s, &leases[2], "ping", json!({})).await["result"].is_object());
    assert_eq!(
        answer(
            &tx,
            &ch,
            r#"mcp {"name":"schedule","arguments":{"action":"list"}}"#
        )
        .await,
        "mcp-success"
    );
    finish_router(stop, handle).await;
    pool.shutdown().await.unwrap();
}
