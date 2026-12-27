#![cfg(unix)]
mod support;

use rustix::process::{Pid, Signal, kill_process, test_kill_process};
use serde_json::json;
use std::{fs, time::Duration};
use support::{Http, Request, bounded};
use tokio::process::Command;

#[tokio::test]
async fn run_warns_about_unrestricted_senders_even_with_logging_off() {
    bounded(async {
        let dir = tempfile::tempdir().unwrap();
        let http = Http::bind().await;
        fs::write(
            dir.path().join("acpclaw.toml"),
            format!(
                r#"
log_level = "off"
state_dir = "state"
default_agent = "local"
[[agents]]
name = "local"
home_dir = "."
command = ["true"]
[channels.weixin]
enabled = true
base_url = "{}"
account_id = "bot"
token = "private-token"
"#,
                http.url
            ),
        )
        .unwrap();
        let daemon = Command::new(env!("CARGO_BIN_EXE_acpclaw"))
            .current_dir(dir.path())
            .arg("run")
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let _poll = http.expect("POST /ilink/bot/getupdates").await;
        let invoke = |name: &str| {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_acpclaw"));
            cmd.arg(name).current_dir(dir.path()).kill_on_drop(true);
            cmd
        };
        assert!(invoke("check").output().await.unwrap().status.success());
        let second = tokio::time::timeout(Duration::from_secs(2), invoke("run").output())
            .await
            .expect("second daemon acquired the same state directory")
            .unwrap();
        assert!(!second.status.success());
        assert!(String::from_utf8_lossy(&second.stderr).contains("already in use"));
        kill_process(
            Pid::from_raw(daemon.id().unwrap() as i32).unwrap(),
            Signal::TERM,
        )
        .unwrap();
        let output = daemon.wait_with_output().await.unwrap();
        let warning = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{warning}");
        assert!(warning.contains("channels.weixin.allow_from"), "{warning}");
        assert!(warning.contains("auto_approve"), "{warning}");
        assert!(!warning.contains("qqbot") && !warning.contains("private-token"));
    })
    .await;
}

async fn typing(req: Request, status: u8) {
    assert_eq!(req.target, "POST /ilink/bot/sendtyping");
    assert_eq!(
        req.body,
        json!({"ilink_user_id":"peer","status":status,"typing_ticket":"ticket","base_info":{"channel_version":"2.2.0"}})
    );
    req.reply(200, json!({"ret":0})).await;
}

#[tokio::test]
async fn daemon_round_trip_and_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let exe = dir.path().join("mock_acp");
    assert!(
        Command::new("rustc")
            .args(["--edition=2024", "tests/fixtures/mock_acp.rs", "-o"])
            .arg(&exe)
            .status()
            .await
            .unwrap()
            .success()
    );
    for signal in [Signal::TERM, Signal::INT] {
        let home = tempfile::tempdir_in(dir.path()).unwrap();
        let http = Http::bind().await;
        let log = home.path().join("child.log");
        fs::create_dir(home.path().join("state")).unwrap();
        fs::write(
            home.path().join("state/weixin-credentials.json"),
            json!({
                "account_id":"bot","bot_token":"fake","ilink_user_id":"peer"
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            home.path().join("acpclaw.toml"),
            format!(
                r#"
state_dir = "state"
default_agent = "mock"
[[agents]]
name = "mock"
home_dir = "."
command = ["{}"]
env = {{ MOCK_ACP_LOG = "child.log" }}
[channels.weixin]
enabled = true
base_url = "{}"

"#,
                exe.display(),
                http.url
            ),
        )
        .unwrap();
        let mut daemon = Command::new(env!("CARGO_BIN_EXE_acpclaw"))
            .current_dir(home.path())
            .arg("run")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        bounded(async {
            let poll = "POST /ilink/bot/getupdates";
            let batch = |id: &str| {
                json!({"ret":0,"get_updates_buf": id,"msgs":[{
                    "message_id":id, "from_user_id":"peer","msg_type":1,"context_token":"ctx",
                    "item_list":[{"type":1,"text_item":{"text":id}}]
                }]})
            };
            let mut hello = batch("hello");
            let mut outsider = batch("denied")["msgs"][0].clone();
            outsider["from_user_id"] = "stranger".into();
            hello["msgs"].as_array_mut().unwrap().insert(0, outsider);
            http.expect(poll).await.reply(200, hello).await;
            let first = http.accept().await;
            let second = http.accept().await;
            let (next, config) = if first.target == poll {
                (first, second)
            } else {
                (second, first)
            };
            assert_eq!(next.target, poll);
            assert_eq!(next.body["get_updates_buf"], "hello");
            assert_eq!(config.target, "POST /ilink/bot/getconfig");
            assert_eq!(config.body,json!({"ilink_user_id":"peer","context_token":"ctx","base_info":{"channel_version":"2.2.0"}}));
            assert_eq!(config.headers["authorization"],"Bearer fake");
            config.reply(200,json!({"ret":0,"typing_ticket":"ticket"})).await;
            typing(http.accept().await,1).await;
            typing(http.accept().await,2).await;
            let reply = http.accept().await;
            assert_eq!(reply.target, "POST /ilink/bot/sendmessage");
            assert_eq!(reply.headers["authorization"], "Bearer fake");
            assert_eq!(reply.body["msg"]["to_user_id"], "peer");
            assert_eq!(reply.body["msg"]["context_token"], "ctx");
            assert_eq!(
                reply.body["msg"]["item_list"][0]["text_item"]["text"],
                "echo:hello"
            );
            reply.reply(200, json!({"ret":0})).await;
            next.reply(200, batch("block")).await;
            let first = http.accept().await;
            let second = http.accept().await;
            let (held, start) = if first.target == poll {(first,second)} else {(second,first)};
            assert_eq!(held.target,poll);
            typing(start,1).await;
            let trace = loop {
                let trace = fs::read_to_string(&log).unwrap();
                if trace.contains("\"block\"") {
                    break trace;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let pid = trace
                .split("pid=")
                .nth(1)
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap();
            let child = Pid::from_raw(pid.parse().unwrap()).unwrap();
            kill_process(Pid::from_raw(daemon.id().unwrap() as i32).unwrap(), signal).unwrap();
            typing(http.accept().await,2).await;
            assert!(daemon.wait().await.unwrap().success());
            assert_eq!(test_kill_process(child), Err(rustix::io::Errno::SRCH));
            let trace = fs::read_to_string(&log).unwrap();
            assert!(!trace.contains("denied"));
            assert_eq!(trace.matches("READY pid=").count(), 1);
            assert!(trace.contains("\"session/cancel\""), "{trace}");
        })
        .await;
    }
}

#[tokio::test]
async fn daemon_ignores_unused_login_and_preserves_unreadable_sessions() {
    for bad in [b"".as_slice(), b"{truncated", b"\xffbad"] {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        fs::create_dir(&state).unwrap();
        for name in ["weixin-credentials.json", "sessions.json", "mcp.sock"] {
            fs::write(state.join(name), bad).unwrap();
        }
        let http = Http::bind().await;
        fs::write(
            dir.path().join("acpclaw.toml"),
            format!(
                r#"
log_level="off"
state_dir="state"
default_agent="mock"
[[agents]]
name="mock"
tools=true
command=["true"]
home_dir="."
[channels.weixin]
enabled=true
token="test-only"
account_id="local"
base_url="{}"
allow_from=["me"]
"#,
                http.url
            ),
        )
        .unwrap();
        let mut daemon = Command::new(env!("CARGO_BIN_EXE_acpclaw"))
            .arg("run")
            .current_dir(dir.path())
            .kill_on_drop(true)
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let run = async {
            let poll = "POST /ilink/bot/getupdates";
            http.expect(poll).await.reply(200,json!({"ret":0,"msgs":[{
                "message_id":"1","from_user_id":"me","item_list":[{"type":1,"text_item":{"text":"/status"}}]
            }]})).await;
            let first = http.accept().await;
            let second = http.accept().await;
            let sent = if first.target == poll { second } else { first };
            assert_eq!(sent.target, "POST /ilink/bot/sendmessage");
            assert!(
                sent.body["msg"]["item_list"][0]["text_item"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("sessions.json")
            );
            assert!(
                sent.body["msg"]["item_list"][0]["text_item"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("mcp.sock")
            );
            sent.reply(200, json!({"ret":0})).await;
        };
        tokio::select! {
            status=daemon.wait()=>panic!("auxiliary file prevented daemon startup: {status:?}"),
            _=bounded(run)=>{}
        }
        kill_process(
            Pid::from_raw(daemon.id().unwrap() as i32).unwrap(),
            Signal::TERM,
        )
        .unwrap();
        let result = bounded(daemon.wait_with_output()).await.unwrap();
        assert!(result.status.success());
        let warning = String::from_utf8_lossy(&result.stderr);
        assert!(
            warning.contains("sessions.json")
                && warning.contains("mcp.sock")
                && !warning.contains("test-only"),
            "{warning}"
        );
        for name in ["weixin-credentials.json", "sessions.json", "mcp.sock"] {
            assert_eq!(fs::read(state.join(name)).unwrap(), bad);
        }
    }
}
