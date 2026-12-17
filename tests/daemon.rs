#![cfg(unix)]
mod support;

use rustix::process::{Pid, Signal, kill_process, test_kill_process};
use serde_json::json;
use std::{fs, time::Duration};
use support::{Http, bounded};
use tokio::process::Command;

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
account_id = "bot"
token = "fake"
allow_from = ["peer"]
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
            http.expect(poll).await.reply(200, batch("hello")).await;
            let first = http.accept().await;
            let second = http.accept().await;
            let (next, reply) = if first.target == poll {
                (first, second)
            } else {
                (second, first)
            };
            assert_eq!(next.target, poll);
            assert_eq!(next.body["get_updates_buf"], "hello");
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
            let _held = http.expect(poll).await;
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
            assert!(daemon.wait().await.unwrap().success());
            assert_eq!(test_kill_process(child), Err(rustix::io::Errno::SRCH));
            let trace = fs::read_to_string(&log).unwrap();
            assert_eq!(trace.matches("READY pid=").count(), 1);
            assert!(trace.contains("\"session/cancel\""), "{trace}");
        })
        .await;
    }
}
