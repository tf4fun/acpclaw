use super::*;

pub(super) async fn answer(
    tx: &mpsc::Sender<InboundMessage>,
    ch: &CapturingChannel,
    text: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    tx.send(inbound(&id, text)).await.unwrap();
    support::bounded(async {
        loop {
            if let Some(s) = ch.sent.lock().unwrap().iter().find_map(|m| {
                matches!(&m.reply_context, ReplyContext::Qqbot{msg_id,..} if *msg_id == id)
                    .then(|| m.text.clone())
            }) {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

async fn seed(pool: &Arc<dyn WorkerPool>, text: &str) -> String {
    let w = worker_of(pool);
    let chat = chat_key("peer-1");
    completed(prompt(&w, &chat, text).await.unwrap());
    let id = session_of(&w, &chat);
    w.new_session(chat).await.unwrap();
    id
}

#[tokio::test]
async fn lists_first_message_and_switches_in_both_directions_after_restart() {
    let s = scenario_with(
        &[("MOCK_ACP_ADVERTISE_MODEL", "1")],
        None,
        PermissionMode::DenyAll,
    );
    let chat = chat_key("peer-1");
    let (pool, _) = start_pool(&s).await;
    let w = worker_of(&pool);
    completed(
        prompt(&w, &chat, "最早的问题 token=HIDDEN\n/approve NO")
            .await
            .unwrap(),
    );
    let old = session_of(&w, &chat);
    completed(prompt(&w, &chat, "later line").await.unwrap());
    let new = w.new_session(chat.clone()).await.unwrap().to_string();
    w.model(chat.clone(), Some("mock-model-1".into()))
        .await
        .unwrap();
    completed(prompt(&w, &chat, "second session").await.unwrap());
    pool.shutdown().await.unwrap();
    drop(w);
    drop(pool);
    let (pool, store) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    let list = answer(&tx, &ch, "/resume").await;
    assert!(
        list.contains("最早的问题") && list.contains("Asia/Shanghai") && list.contains("/resume 1"),
        "{list}"
    );
    for private in [
        "HIDDEN",
        "later line",
        "/approve",
        "<memory_context>",
        &old,
        &new,
    ] {
        assert!(!list.contains(private), "{list}");
    }
    assert_eq!(answer(&tx, &ch, "/sessions").await, list);
    assert_eq!(read_log(&s.log).matches("\"session/load\"").count(), 0);
    assert!(answer(&tx, &ch, "/sessions 1").await.contains("已恢复"));
    assert_eq!(
        store
            .session(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .to_string(),
        old
    );
    assert_eq!(answer(&tx, &ch, "继续").await, "echo:继续");
    let listed = answer(&tx, &ch, "/resume").await;
    assert!(listed.contains("second session"), "{listed}");
    assert!(
        answer(&tx, &ch, "/model")
            .await
            .starts_with("current model: mock-model-1")
    );
    assert!(answer(&tx, &ch, "/resume 1").await.contains("已恢复"));
    assert_eq!(session_of(&worker_of(&pool), &chat), new);
    let log = read_log(&s.log);
    assert_eq!(log.matches("\"session/load\"").count(), 2);
    assert_eq!(log.matches("\"session/new\"").count(), 2);
    let continued = log.lines().find(|l| l.contains("继续")).unwrap();
    assert!(continued.contains(&old) && !continued.contains("memory_context"));
    assert!(!transcripts(&s.home).contains("HISTORY-REPLAY"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn keeps_five_used_sessions_and_does_not_interpret_invalid_numbers_as_prompts() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let mut ids = Vec::new();
    for n in 0..7 {
        ids.push(seed(&pool, &format!("topic-{n} {}END", "图".repeat(80))).await);
    }
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    let before = w.new_session(chat.clone()).await.unwrap().to_string();
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    let list = answer(&tx, &ch, "/resume").await;
    assert_eq!(list.matches("topic-").count(), 5, "{list}");
    assert!(!list.contains("END") && !list.contains("topic-1") && !list.contains("topic-0"));
    for (i, n) in (2..=6).rev().enumerate() {
        assert!(
            list.lines()
                .find(|l| l.contains(&format!("topic-{n}")))
                .unwrap()
                .starts_with(&format!("{}.", i + 1))
        );
    }
    for arg in [
        "0",
        "6",
        "-1",
        "1 yes",
        "1.0",
        "session-id",
        "1234567890123456789012345",
    ] {
        assert!(
            answer(&tx, &ch, &format!("/resume {arg}"))
                .await
                .contains("/resume")
        );
    }
    assert_eq!(session_of(&w, &chat), before);
    assert!(answer(&tx, &ch, "/resume 5").await.contains("已恢复"));
    assert_eq!(session_of(&w, &chat), ids[2]);
    assert_eq!(read_log(&s.log).matches("\"session/prompt\"").count(), 7);
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn unsupported_and_rejected_load_preserve_active_session_and_snapshot() {
    for (env, why) in [
        (("MOCK_ACP_LOAD_SUPPORTED", "0"), "不支持"),
        (("MOCK_ACP_LOAD_REJECT", "1"), "恢复失败"),
    ] {
        let s = scenario_with(&[env], None, PermissionMode::DenyAll);
        let (pool, _) = start_pool(&s).await;
        seed(&pool, "first").await;
        let w = worker_of(&pool);
        let chat = chat_key("peer-1");
        let current = session_of(&w, &chat);
        let ch = CapturingChannel::new();
        let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
        let path = s.state_dir.join("sessions.json");
        let before = fs::read(&path).unwrap();
        if why == "不支持" {
            assert!(answer(&tx, &ch, "/resume").await.contains(why));
        }
        let error = answer(&tx, &ch, "/resume 1").await;
        assert!(error.contains(why), "{error}");
        assert_eq!(fs::read(path).unwrap(), before);
        assert_eq!(answer(&tx, &ch, "after").await, "echo:after");
        assert_eq!(session_of(&w, &chat), current);
        let log = read_log(&s.log);
        assert_eq!(log.matches("\"session/new\"").count(), 2);
        assert_eq!(
            log.matches("\"session/load\"").count(),
            usize::from(why == "恢复失败")
        );
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn only_the_original_private_chat_can_list_or_select_history() {
    for shared in [false, true] {
        let mut s = scenario_with(&[], None, PermissionMode::DenyAll);
        if shared {
            s.agent.session_scope = SessionScope::Shared;
        }
        let (pool, _) = start_pool(&s).await;
        seed(&pool, "PRIVATE-ONE").await;
        let ch = CapturingChannel::new();
        let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
        for (i, peer, kind) in [(0, "peer-2", ChatType::Dm), (1, "peer-1", ChatType::Group)] {
            for (j, cmd) in ["/resume", "/sessions 1"].iter().enumerate() {
                let mut msg = inbound(&format!("{i}-{j}"), cmd);
                msg.chat.chat_id = peer.into();
                msg.peer_id = peer.into();
                msg.chat.chat_type = kind;
                let prev = ch.texts().len();
                tx.send(msg).await.unwrap();
                support::bounded(async {
                    while ch.texts().len() == prev {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await;
                let response = ch.texts().pop().unwrap();
                assert!(
                    !response.contains("PRIVATE-ONE")
                        && !response.contains("echo:")
                        && !response.contains("已恢复"),
                    "{response}"
                );
            }
        }
        if shared {
            assert!(answer(&tx, &ch, "/resume").await.contains("共享"));
            assert!(!ch.joined().contains("PRIVATE-ONE"));
        }
        assert!(!read_log(&s.log).contains("\"session/load\""));
        assert_eq!(read_log(&s.log).matches("\"session/prompt\"").count(), 1);
        finish_router(stop, task).await;
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn queued_switch_can_be_stopped_during_load_and_does_not_retire_the_current_session() {
    let s = scenario_with(
        &[("MOCK_ACP_STALL_ONCE", "session/load")],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, _) = start_pool(&s).await;
    let old = seed(&pool, "first").await;
    let chat = chat_key("peer-1");
    let current = session_of(&worker_of(&pool), &chat);
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    tx.send(inbound("a", "block-before")).await.unwrap();
    wait_log_contains(&s.log, "block-before").await;
    tx.send(inbound("b", "/resume 1")).await.unwrap();
    let list = answer(&tx, &ch, "/queue").await;
    assert!(list.contains("/resume 1"), "{list}");
    assert!(!read_log(&s.log).contains("session/load"));
    assert!(answer(&tx, &ch, "/stop").await.contains("cancelled"));
    wait_log_contains(&s.log, "STALLED session/load").await;
    tx.send(inbound("c", "after-stop")).await.unwrap();
    assert!(answer(&tx, &ch, "/stop").await.contains("cancelled"));
    wait_captured(&ch, "echo:after-stop").await;
    assert_eq!(session_of(&worker_of(&pool), &chat), current);
    assert!(answer(&tx, &ch, "/resume 1").await.contains("已恢复"));
    assert_eq!(session_of(&worker_of(&pool), &chat), old);
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn pre_history_json_remains_selectable_after_new_without_inventing_a_title() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    fs::create_dir_all(&s.state_dir).unwrap();
    let legacy = serde_json::json!([{"key":turn_key("peer-1"),"session_id":"legacy-old"}]);
    fs::write(s.state_dir.join("sessions.json"), legacy.to_string()).unwrap();
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    assert!(answer(&tx, &ch, "/new").await.contains("new session"));
    assert!(answer(&tx, &ch, "/resume").await.contains("无摘要"));
    assert!(answer(&tx, &ch, "/resume 1").await.contains("已恢复"));
    assert_eq!(
        session_of(&worker_of(&pool), &chat_key("peer-1")),
        "legacy-old"
    );
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn returning_to_an_old_session_cannot_undo_a_chat_model_reset() {
    let s = scenario_with(
        &[
            ("MOCK_ACP_ADVERTISE_MODEL", "1"),
            ("MOCK_ACP_RESTORE_MODEL", "1"),
        ],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, store) = start_pool(&s).await;
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    w.model(chat.clone(), Some("mock-model-1".into()))
        .await
        .unwrap();
    seed(&pool, "first").await;
    // 0.5 knew the override, but did not save the original selector.
    for peer in ["before", "after"] {
        save_session(&store, peer, peer, Some("mock-model-1")).await;
        w.new_session(chat_key(peer)).await.unwrap();
    }
    for (peer, reset_first) in [("after", false), ("before", true), ("peer-1", true)] {
        let chat = chat_key(peer);
        if !reset_first {
            w.resume(chat.clone(), Some(1), "UTC").await.unwrap();
        }
        assert_eq!(
            w.model(chat.clone(), Some("reset".into()))
                .await
                .unwrap()
                .current,
            "default-model",
            "reset for {peer}"
        );
        if reset_first {
            w.resume(chat.clone(), Some(1), "UTC").await.unwrap();
        }
        assert_eq!(
            w.model(chat, None).await.unwrap().current,
            "default-model",
            "{peer}"
        );
    }
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn recent_sessions_never_include_generated_paths_or_unattended_prompt_text() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = router_with(
        &s,
        pool.clone(),
        vec![ch.clone()],
        vec![unattended_job("silent-answer", "")],
    );
    query_until(&tx, &ch, "/jobs", "nightly (test-agent): silent").await;
    finish_router(stop, task).await;
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    w.new_session(chat.clone()).await.unwrap();
    seed(
        &pool,
        "[Attachment saved: .inbox/private.jpg (image/jpeg)]\ncaption",
    )
    .await;
    let list = w.resume(chat, None, "UTC").await.unwrap();
    assert!(
        list.contains("[附件]") && list.contains("[定时任务]"),
        "{list}"
    );
    let disk = fs::read_to_string(s.state_dir.join("sessions.json")).unwrap();
    for text in [list, disk] {
        assert!(
            !text.contains("private.jpg") && !text.contains("silent-answer"),
            "{text}"
        );
    }
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn stopped_first_prompt_is_used_for_new_and_resume_but_never_replayed() {
    let mut s = scenario_with(&[], None, PermissionMode::DenyAll);
    s.agent.save_memory_on_new = true;
    let (pool, store) = start_pool(&s).await;
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    let _ = answer(&tx, &ch, "/new").await;
    let first = session_of(&w, &chat);
    tx.send(inbound("pending", "block-long-task"))
        .await
        .unwrap();
    wait_log_contains(&s.log, "block-long-task").await;
    assert!(answer(&tx, &ch, "/stop").await.contains("cancelled"));
    assert!(answer(&tx, &ch, "/new").await.contains("new session"));
    let list = answer(&tx, &ch, "/resume").await;
    assert!(list.contains("block-long-task"), "{list}");
    assert!(answer(&tx, &ch, "/resume 1").await.contains("已恢复"));
    assert_eq!(session_of(&w, &chat), first);
    assert!(
        !store
            .session_record(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .empty
    );
    assert_eq!(answer(&tx, &ch, "next").await, "echo:next");
    let log = read_log(&s.log);
    assert_eq!(log.matches("<memory_context>").count(), 1, "{log}");
    assert_eq!(log.matches("block-long-task").count(), 1);
    assert_eq!(log.matches("[Save memory]").count(), 1);
    assert!(!transcripts(&s.home).contains("block-long-task"));
    assert!(!ch.joined().contains("partial-"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn sent_first_timeout_is_in_history_with_private_title() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, store) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let job = unattended_job("block-timeout", "timeout_secs=60");
    let (_tx, stop, task) = router_with(&s, pool.clone(), vec![ch.clone()], vec![job]);
    wait_log_contains(&s.log, "block-timeout").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    wait_captured(&ch, "timeout").await;
    finish_router(stop, task).await;
    assert!(
        !store
            .session_record(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .empty
    );
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    answer(&tx, &ch, "/new").await;
    let list = answer(&tx, &ch, "/resume").await;
    assert!(
        list.contains("[定时任务]") && !list.contains("block-timeout"),
        "{list}"
    );
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_first_request_and_cancel_before_send_leave_no_history() {
    let mut s = scenario_with(
        &[("MOCK_ACP_STALL_ONCE", "session/new")],
        None,
        PermissionMode::DenyAll,
    );
    s.agent.save_memory_on_new = true;
    let (pool, store) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    tx.send(inbound("blocked", "never-send")).await.unwrap();
    wait_log_contains(&s.log, "STALLED session/new").await;
    assert!(answer(&tx, &ch, "/stop").await.contains("cancelled"));
    answer(&tx, &ch, "/new").await;
    assert!(answer(&tx, &ch, "not-signed-in").await.contains("error"));
    assert!(
        store
            .session_record(&turn_key("peer-1"))
            .unwrap()
            .unwrap()
            .empty
    );
    answer(&tx, &ch, "/new").await;
    assert!(answer(&tx, &ch, "/resume").await.contains("暂无"));
    let log = read_log(&s.log);
    assert!(
        !log.contains("never-send") && !log.contains("[Save memory]"),
        "{log}"
    );
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

fn unavailable_photo() -> acpclaw::types::InboundAttachment {
    acpclaw::types::InboundAttachment {
        filename: "private.png".into(),
        content_type: Some("image/png".into()),
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        url: "about:invalid".parse().unwrap(),
        aes_key: None,
    }
}

#[tokio::test]
async fn shutdown_keeps_the_dispatched_first_turn_but_never_runs_the_backlog_or_waiting_photo() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    tx.send(inbound("1", "block-before-shutdown"))
        .await
        .unwrap();
    wait_log_contains(&s.log, "block-before-shutdown").await;
    let old = session_of(&worker_of(&pool), &chat_key("peer-1"));
    tx.send(inbound("2", "never-after-shutdown")).await.unwrap();
    let mut photo = inbound("3", "");
    photo.attachments.push(unavailable_photo());
    for mut msg in [photo, inbound("4", "/queue")] {
        msg.chat = chat_key("peer-2");
        msg.peer_id = "peer-2".into();
        tx.send(msg).await.unwrap();
    }
    wait_captured(&ch, "1. [附件]").await;
    assert!(answer(&tx, &ch, "/queue").await.contains("排队 1 条"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();

    let (pool, store) = start_pool(&s).await;
    assert!(store.session_record(&turn_key("peer-2")).unwrap().is_none());
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    w.new_session(chat.clone()).await.unwrap();
    let list = w.resume(chat.clone(), None, "UTC").await.unwrap();
    assert!(list.contains("block-before-shutdown"), "{list}");
    w.resume(chat.clone(), Some(1), "UTC").await.unwrap();
    assert_eq!(session_of(&w, &chat), old);
    assert_eq!(read_log(&s.log).matches("\"session/prompt\"").count(), 1);
    assert!(transcripts(&s.home).is_empty());
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn merged_title_uses_the_first_body_then_a_quote_then_the_attachment_label() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    for (case, caption, expected) in [
        ("a", Some("  看看这张图\n第二行"), "看看这张图"),
        ("b", Some(""), "引用文字"),
        ("c", None, "[附件]"),
    ] {
        let mut photo = inbound(case, "");
        photo.attachments.push(unavailable_photo());
        tx.send(photo).await.unwrap();
        if let Some(text) = caption {
            let mut msg = inbound(&format!("caption-{case}"), text);
            if text.is_empty() {
                msg.quote = Some("引用文字".into());
            }
            tx.send(msg).await.unwrap();
        }
        assert!(answer(&tx, &ch, "/new").await.contains("new session"));
        let list = answer(&tx, &ch, "/resume").await;
        let latest = list.lines().find(|l| l.starts_with("1.")).unwrap();
        assert!(latest.ends_with(expected), "{list}");
    }
    assert_eq!(read_log(&s.log).matches("\"session/prompt\"").count(), 3);
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn titles_use_the_body_before_a_quote_and_render_in_the_current_reminder_timezone() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, _) = start_pool(&s).await;
    let ch = CapturingChannel::new();
    let (tx, stop, task) = spawn_router(&s, pool.clone(), ch.clone());
    for (id, text, quote) in [
        ("a", "问题第一行\n问题第二行", "[引用: 别人的话]"),
        ("b", "", "[引用: 只有引用]"),
    ] {
        let mut msg = inbound(id, text);
        msg.quote = Some(quote.into());
        tx.send(msg).await.unwrap();
        assert!(answer(&tx, &ch, "/new").await.contains("new session"));
    }
    let list = answer(&tx, &ch, "/resume").await;
    assert!(
        list.contains("问题第一行") && list.contains("只有引用"),
        "{list}"
    );
    assert!(
        !list.contains("别人的话") && !list.contains("问题第二行"),
        "{list}"
    );
    assert!(transcripts(&s.home).contains("别人的话"));
    assert!(list.contains("Asia/Shanghai"));
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();

    let path = s.state_dir.join("sessions.json");
    let mut json: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let preview = &mut json[0]["previous"][1]["preview"];
    assert_eq!(preview["title"], "问题第一行");
    assert!(preview["at"].is_u64());
    preview["at"] = serde_json::json!(1_704_067_200);
    fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
    let (pool, _) = start_pool(&s).await;
    let mut cfg:Config=toml::from_str("default_agent='test-agent'\ntimezone='America/New_York'\n[[agents]]\nname='test-agent'\nhome_dir='.'\ncommand=['true']").unwrap();
    cfg.agents[0] = s.agent.clone();
    cfg.state_dir = s.state_dir.clone();
    let ch = CapturingChannel::new();
    let (tx, stop, task) = start_router(cfg, pool.clone(), vec![ch.clone()]);
    let list = answer(&tx, &ch, "/sessions").await;
    assert!(
        list.contains("2023-12-31 19:00:00 America/New_York 问题第一行"),
        "{list}"
    );
    finish_router(stop, task).await;
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn forced_restart_after_first_stop_warns_once_if_auto_load_fails() {
    let s = scenario_with(
        &[("MOCK_ACP_LOAD_REJECT", "1")],
        None,
        PermissionMode::DenyAll,
    );
    let (pool, _) = start_pool(&s).await;
    let w = worker_of(&pool);
    let chat = chat_key("peer-1");
    let pid = wait_ready_pid(&w, &chat).await;
    let mut pending = w.prompt(chat.clone(), "ignore-cancel".into());
    tokio::select! {
        _=&mut pending => panic!("prompt returned early"),
        _=wait_log_contains(&s.log,"ignore-cancel") => {}
    }
    assert!(w.cancel(chat.clone()).await.unwrap());
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(4)).await;
    tokio::time::resume();
    expect_cancelled(pending).await;
    wait_pid_changes(&w, &chat, pid).await;
    completed(prompt(&w, &chat, "continue").await.unwrap());
    assert!(
        w.take_notice(&chat)
            .is_some_and(|n| n.contains("未能恢复旧会话"))
    );
    assert!(w.take_notice(&chat).is_none());
    let log = read_log(&s.log);
    assert_eq!(log.matches("<memory_context>").count(), 2);
    assert_eq!(log.matches("ignore-cancel").count(), 1);
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_waits_for_the_finished_first_turn_to_acquire_the_session_writer() {
    let s = scenario_with(&[], None, PermissionMode::DenyAll);
    let (pool, store) = PausedStore::start(&s, true).await;
    let ch = CapturingChannel::new();
    let (tx, shutdown, task) = spawn_router(&s, pool.clone(), ch);
    tx.send(inbound("1", "first writer")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), store.paused.cancelled())
        .await
        .expect("the first reply must reach the session writer");
    // The reply has arrived and /stop cannot claim it. A different chat
    // still owns the writer, so no blocking commit has been spawned yet.
    assert!(!worker_of(&pool).cancel(chat_key("peer-1")).await.unwrap());
    shutdown.cancel();
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(1)).await;
    tokio::time::resume();
    store.release.cancel();
    finish_router(shutdown, task).await;
    pool.shutdown().await.unwrap();

    let saved = state::open(&s.state_dir).await.unwrap();
    let row = saved.session_record(&turn_key("peer-1")).unwrap().unwrap();
    assert!(!row.empty, "shutdown discarded the completed first turn");
    assert_eq!(row.preview.unwrap().title, "first writer");
    assert_eq!(transcripts(&s.home).matches("echo:first writer").count(), 1);
    assert_eq!(read_log(&s.log).matches("\"session/prompt\"").count(), 1);
}
