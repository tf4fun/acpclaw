//! CLI-level tests for the `check` subcommand (Milestone M1).

mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn run_cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_acpclaw"))
        .args(args)
        .output()
        .unwrap()
}

fn write_executable(path: &Path) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, "#!/bin/sh\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

fn combined(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Write a config file into `dir` and return its path. `home/` and `bin/`
/// are created next to it so relative `home_dir` resolution is exercised.
fn scenario(dir: &Path, agent_command: &str, extra: &str) -> PathBuf {
    fs::create_dir_all(dir.join("home")).unwrap();
    let exe = dir.join("bin").join("agent-bin");
    write_executable(&exe);
    let command = agent_command.replace("{EXE}", &exe.display().to_string());
    let state_dir = dir.join("state");
    let body = format!(
        "log_level = \"info\"\n\
         state_dir = \"{}\"\n\
         default_agent = \"personal\"\n\
         \n\
         [[agents]]\n\
         name = \"personal\"\n\
         home_dir = \"home\"\n\
         command = [{command}]\n\
         {extra}\n",
        state_dir.display()
    );
    let path = dir.join("acpclaw.toml");
    fs::write(&path, body).unwrap();
    path
}

#[test]
fn check_succeeds_for_a_valid_config_with_disabled_channels() {
    let dir = tempfile::tempdir().unwrap();
    // Disabled channels keep env-var names that are not set in the
    // environment: `check` must not resolve secrets for disabled channels.
    let extra = "\
         [channels.weixin]\n\
         enabled = false\n\
         [channels.qqbot]\n\
         enabled = false\n\
         app_id_env = \"ACPCAW_CLI_TEST_MISSING_APP\"\n\
         client_secret_env = \"ACPCAW_CLI_TEST_MISSING_SECRET\"\n";
    let path = scenario(dir.path(), "\"{EXE}\"", extra);
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(output.status.success(), "output: {}", combined(&output));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("configuration OK"),
        "stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn check_fails_with_field_specific_error_for_missing_binary() {
    let dir = tempfile::tempdir().unwrap();
    let path = scenario(
        dir.path(),
        "\"/definitely/missing/agent-binary\"",
        "[channels.weixin]\nenabled = false\n",
    );
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    let text = combined(&output);
    assert!(text.contains("command"), "stderr+stdout: {text}");
    assert!(text.contains("not found"), "stderr+stdout: {text}");
}

#[test]
fn check_fails_for_missing_home_dir() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("home")).unwrap();
    let exe = dir.path().join("agent-bin");
    write_executable(&exe);
    let body = format!(
        "[[agents]]\nname = \"a\"\nhome_dir = \"{}\"\ncommand = [\"{}\"]\n",
        dir.path().join("no-such-home").display(),
        exe.display()
    );
    let path = dir.path().join("acpclaw.toml");
    fs::write(&path, body).unwrap();
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    let text = combined(&output);
    assert!(text.contains("home_dir"), "{text}");
}

#[test]
fn check_fails_for_ambiguous_routes_and_invalid_secret_pairs() {
    let dir = tempfile::tempdir().unwrap();
    let exe = dir.path().join("agent-bin");
    write_executable(&exe);
    let home1 = dir.path().join("home1");
    let home2 = dir.path().join("home2");
    fs::create_dir_all(&home1).unwrap();
    fs::create_dir_all(&home2).unwrap();
    let body = format!(
        "[[agents]]\n\
         name = \"a\"\nhome_dir = \"{h1}\"\ncommand = [\"{exe}\"]\n\
         routes = [{{ channel = \"qqbot\", chat_id = \"grp-1\" }}]\n\
         [[agents]]\n\
         name = \"b\"\nhome_dir = \"{h2}\"\ncommand = [\"{exe}\"]\n\
         routes = [{{ channel = \"qqbot\", chat_id = \"grp-1\" }}]\n",
        h1 = home1.display(),
        h2 = home2.display(),
        exe = exe.display()
    );
    let path = dir.path().join("acpclaw.toml");
    fs::write(&path, body).unwrap();
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    let text = combined(&output);
    assert!(text.contains("ambiguous"), "{text}");

    let body = "[[agents]]\n\
                name = \"a\"\nhome_dir = \".\"\ncommand = [\"true\"]\n\
                [channels.weixin]\nenabled = true\ntoken = \"t\"\ntoken_env = \"SOME_ENV\"\n";
    fs::write(&path, body).unwrap();
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    let text = combined(&output);
    assert!(text.contains("token"), "{text}");
    assert!(text.contains("mutually exclusive"), "{text}");
}

#[test]
fn check_fails_for_parse_errors_and_missing_config_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("acpclaw.toml");
    fs::write(&path, "this is not [ valid toml").unwrap();
    let output = run_cli(&["check", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    assert!(combined(&output).contains("parse"), "{}", combined(&output));

    let output = run_cli(&[
        "check",
        "--config",
        dir.path().join("missing.toml").to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(combined(&output).contains("read"), "{}", combined(&output));
}

#[test]
fn run_requires_at_least_one_enabled_channel() {
    let dir = tempfile::tempdir().unwrap();
    let path = scenario(
        dir.path(),
        "\"{EXE}\"",
        "[channels.weixin]\nenabled = false\n[channels.qqbot]\nenabled = false\n",
    );
    let output = run_cli(&["run", "--config", path.to_str().unwrap()]);
    assert!(!output.status.success());
    assert!(
        combined(&output).contains("at least one channel"),
        "{}",
        combined(&output)
    );
}

#[tokio::test]
async fn weixin_login_is_independent_of_agent_validation() {
    use serde_json::json;
    let http = support::Http::bind().await;
    let dir = tempfile::tempdir().unwrap();
    // The agent workspace and binary do not exist, but login bootstrap must
    // not care: it needs only a valid base URL and a writable state dir.
    let body = format!(
        "state_dir = \"{}\"\n\
         [[agents]]\n\
         name = \"a\"\nhome_dir = \"{}\"\ncommand = [\"/definitely/missing/bin\"]\n\
         [channels.weixin]\nbase_url = \"{}\"\n",
        dir.path().join("state").display(),
        dir.path().join("missing-home").display(),
        http.url
    );
    let path = dir.path().join("acpclaw.toml");
    fs::write(&path, body).unwrap();

    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_acpclaw"));
    cmd.arg("weixin-login")
        .arg("--config")
        .arg(path)
        .kill_on_drop(true);
    let server = async {
        let req = http
            .expect("GET /ilink/bot/get_bot_qrcode?bot_type=3")
            .await;
        assert!(req.body.is_null());
        assert!(!req.headers.contains_key("authorization"));
        req.reply(
            200,
            json!({"qrcode":"ticket","qrcode_img_content":"https://example.org/qr"}),
        )
        .await;
        http.expect("GET /ilink/bot/get_qrcode_status?qrcode=ticket").await
            .reply(200,json!({"status":"confirmed","bot_token":"private-token","ilink_bot_id":"id","ilink_user_id":"user"})).await;
    };
    let (output, ()) = support::bounded(async { tokio::join!(cmd.output(), server) }).await;
    let output = output.unwrap();
    let text = combined(&output);
    assert!(output.status.success(), "{text}");
    assert!(text.contains("https://example.org/qr"), "{text}");
    assert!(!text.contains("private-token"), "{text}");
    assert!(!text.contains("home_dir"), "{text}");
    assert!(dir.path().join("state").is_dir());
}

#[test]
fn weixin_login_rejects_a_bad_base_url_before_writing_state() {
    let dir = tempfile::tempdir().unwrap();
    let body = format!(
        "state_dir = \"{}\"\n\
         [[agents]]\n\
         name = \"a\"\nhome_dir = \"{}\"\ncommand = [\"true\"]\n\
         [channels.weixin]\nbase_url = \"not-a-url\"\n",
        dir.path().join("state").display(),
        dir.path().join("home").display()
    );
    let path = dir.path().join("acpclaw.toml");
    fs::write(&path, body).unwrap();

    let output = run_cli(&["weixin-login", "--config", path.to_str().unwrap()]);
    let text = combined(&output);
    assert!(!output.status.success());
    assert!(text.contains("base_url"), "{text}");
    assert!(!dir.path().join("state").exists());
}

#[test]
fn readme_configuration_parses() {
    let example = include_str!("../README.md")
        .split_once("```toml\n")
        .unwrap()
        .1
        .split_once("```")
        .unwrap()
        .0;
    toml::from_str::<acpclaw::config::Config>(example).unwrap();
}
