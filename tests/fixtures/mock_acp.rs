//! Std-only mock ACP agent speaking real ACP stdio NDJSON.
//!
//! Compiled directly with `rustc --edition=2024` by `tests/acp_worker.rs`
//! into a temporary directory (no Cargo dependencies, hence the small
//! hand-rolled JSON helpers below). Behaviour is scripted through
//! environment variables and prompt-text triggers:
//!
//! * `MOCK_ACP_LOG` — append `READY`/`RECV` lines to this file.
//! * `MOCK_MARKER` — echoed in the `READY` line (env plumbing check).
//! * `MOCK_ACP_LOAD_SUPPORTED=0` — do not advertise `loadSession`.
//! * `MOCK_ACP_LOAD_REJECT=1` — answer `session/load` with an error.
//! * `MOCK_ACP_ADVERTISE_MODEL=1` — advertise a model config option with
//!   values `default-model` and `mock-model-1`.
//! * `MOCK_ACP_PERM_OPTIONS=allow_once,reject_once` — permission kinds to
//!   offer (default: all four).
//! * `MOCK_ACP_SPLIT_UTF8=1` — write each stdout line in two flushes,
//!   splitting inside the first multi-byte character.
//! * `MOCK_ACP_FAIL_INITIALIZE=1` — answer `initialize` with an error.
//!
//! Prompt triggers (substring match on the prompt text):
//! * `crash` — send one chunk, then exit(42) without responding.
//! * `block` — send one chunk, wait for `session/cancel`, then answer
//!   the prompt with stop reason `cancelled`.
//! * `perm` — send `session/request_permission`, wait for the response,
//!   then reply `perm:<outcome>;echo:<text>`.
//! * otherwise — reply `echo:<text>` in three agent-message chunks,
//!   interleaved with a thought chunk and a tool-call update.
//!
//! `session/load` replays one history chunk before responding, which a
//! correct client must ignore (it is not echo output).

use std::collections::HashMap;
use std::env;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Write};
use std::process;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

// ---------- tiny JSON helpers (std only) ----------

fn json_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Decode the JSON string starting at `chars[start]` (which must be `"`).
/// Returns the decoded value and the index just past the closing quote.
fn decode_json_string(chars: &[char], start: usize) -> Option<(String, usize)> {
    if chars.get(start) != Some(&'"') {
        return None;
    }
    let mut out = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        match chars[i] {
            '"' => return Some((out, i + 1)),
            '\\' => {
                i += 1;
                match chars.get(i) {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('/') => out.push('/'),
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some('t') => out.push('\t'),
                    Some('b') => out.push('\u{0008}'),
                    Some('f') => out.push('\u{000c}'),
                    Some('u') => {
                        let hex = |from: usize| -> Option<u32> {
                            let slice = chars.get(from..from + 4)?;
                            let text: String = slice.iter().collect();
                            u32::from_str_radix(&text, 16).ok()
                        };
                        let code = hex(i + 1)?;
                        i += 4;
                        if (0xd800..0xdc00).contains(&code) {
                            // High surrogate: expect a following \uXXXX low part.
                            if chars.get(i + 1) == Some(&'\\') && chars.get(i + 2) == Some(&'u') {
                                let low = hex(i + 3)?;
                                let combined = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                                out.push(char::from_u32(combined).unwrap_or('\u{fffd}'));
                                i += 6;
                                continue;
                            }
                            out.push('\u{fffd}');
                        } else {
                            out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                        }
                    }
                    _ => return None,
                }
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    None
}

/// Find `"field":"..."` (allowing whitespace) anywhere in `line`.
fn string_field(line: &str, field: &str) -> Option<String> {
    string_field_after(line, field, 0)
}

fn string_field_after(line: &str, field: &str, after_byte: usize) -> Option<String> {
    let needle = format!("\"{field}\"");
    let chars: Vec<char> = line.chars().collect();
    // Byte<->char index helpers over the (short) line.
    let char_index_of_byte = |byte_pos: usize| -> usize {
        let mut seen = 0usize;
        let mut index = 0usize;
        for ch in line.chars() {
            if seen >= byte_pos {
                break;
            }
            seen += ch.len_utf8();
            index += 1;
        }
        index
    };

    let mut search_from = after_byte;
    loop {
        let pos = line[search_from..].find(&needle)? + search_from;
        let mut i = char_index_of_byte(pos) + needle.chars().count();
        while i < chars.len() && chars[i].is_whitespace() {
            i += 1;
        }
        if chars.get(i) != Some(&':') {
            // This occurrence was a string *value* (e.g. `"type":"text"`),
            // not a key. Keep searching after it.
            search_from = pos + needle.len();
            continue;
        }
        i += 1;
        while i < chars.len() && chars[i].is_whitespace() {
            i += 1;
        }
        return decode_json_string(&chars, i).map(|(value, _)| value);
    }
}

/// Raw token of `"id":<value>` (number or string), preserved verbatim so
/// responses can echo it exactly.
fn raw_id(line: &str) -> Option<String> {
    let pos = line.find("\"id\":")?;
    let rest = &line[pos + 5..];
    let rest = rest.trim_start();
    if let Some(stripped) = rest.strip_prefix('"') {
        let end = stripped.find('"')?;
        Some(format!("\"{}\"", &stripped[..end]))
    } else {
        let end = rest.find([',', '}', '\n']).unwrap_or(rest.len());
        let token = rest[..end].trim();
        if token.is_empty() {
            None
        } else {
            Some(token.to_string())
        }
    }
}

// ---------- mock agent ----------

struct Mock {
    log_path: Option<String>,
    pid: u32,
    load_supported: bool,
    load_reject: bool,
    advertise_model: bool,
    fail_initialize: bool,
    split_utf8: bool,
    perm_options: Vec<String>,
    session_counter: u64,
    sessions: HashMap<String, ()>,
    pending_block: Option<(String, String)>,
    /// (permission request id, prompt request id, session id, prompt text)
    pending_perm: Option<(String, String, String, String)>,
    perm_counter: u64,
    stdout: std::io::Stdout,
}

impl Mock {
    fn log(&self, line: &str) {
        if let Some(path) = &self.log_path {
            if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
                let _ = writeln!(file, "{line}");
                let _ = file.flush();
            }
        }
    }

    fn send_line(&mut self, line: &str) {
        if self.split_utf8 {
            let bytes = line.as_bytes();
            if let Some(pos) = bytes.iter().position(|byte| *byte >= 0x80) {
                let split = pos + 1;
                let _ = self.stdout.write_all(&bytes[..split]);
                let _ = self.stdout.flush();
                thread::sleep(Duration::from_millis(40));
                let _ = self.stdout.write_all(&bytes[split..]);
                let _ = self.stdout.write_all(b"\n");
                let _ = self.stdout.flush();
                return;
            }
        }
        let _ = writeln!(self.stdout, "{line}");
        let _ = self.stdout.flush();
    }

    fn send_result(&mut self, id_raw: &str, result_json: &str) {
        self.send_line(&format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":{id_raw},\"result\":{result_json}}}"
        ));
    }

    fn send_error(&mut self, id_raw: &str, code: i64, message: &str) {
        self.send_line(&format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":{id_raw},\"error\":{{\"code\":{code},\"message\":\"{}\"}}}}",
            json_escape(message)
        ));
    }

    fn send_update(&mut self, session_id: &str, update_json: &str) {
        self.send_line(&format!(
            "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"{}\",\"update\":{update_json}}}}}",
            json_escape(session_id)
        ));
    }

    fn send_agent_chunk(&mut self, session_id: &str, text: &str) {
        self.send_update(
            session_id,
            &format!(
                "{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"{}\"}}}}",
                json_escape(text)
            ),
        );
    }

    fn send_prompt_response(&mut self, prompt_id_raw: &str, stop_reason: &str) {
        self.send_result(
            prompt_id_raw,
            &format!("{{\"stopReason\":\"{stop_reason}\"}}"),
        );
    }

    fn model_options_json(&self, current: &str) -> String {
        format!(
            "{{\"id\":\"model\",\"name\":\"Model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"{}\",\"options\":[{{\"value\":\"default-model\",\"name\":\"Default model\"}},{{\"value\":\"mock-model-1\",\"name\":\"Mock Model 1\"}}]}}",
            json_escape(current)
        )
    }

    fn with_model_options(&self, base_result: &str) -> String {
        if !self.advertise_model {
            return base_result.to_string();
        }
        let inner = &base_result[1..base_result.len() - 1];
        let prefix = if inner.is_empty() { "" } else { "," };
        format!(
            "{{{inner}{prefix}\"configOptions\":[{}]}}",
            self.model_options_json("default-model")
        )
    }

    /// Reply with `reply_text` split into three ordered agent chunks,
    /// interleaved with non-text updates a client must ignore.
    fn send_normal_reply(&mut self, session_id: &str, prompt_id_raw: &str, reply_text: &str) {
        self.send_update(
            session_id,
            "{\"sessionUpdate\":\"agent_thought_chunk\",\"content\":{\"type\":\"text\",\"text\":\"thinking-out-loud\"}}",
        );
        let chars: Vec<char> = reply_text.chars().collect();
        let third = chars.len() / 3;
        let cuts = [0, third, third * 2, chars.len()];
        for window in cuts.windows(2) {
            let chunk: String = chars[window[0]..window[1]].iter().collect();
            if !chunk.is_empty() {
                self.send_agent_chunk(session_id, &chunk);
            }
            self.send_update(
                session_id,
                "{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"tool-1\",\"title\":\"Working\",\"kind\":\"execute\",\"status\":\"completed\",\"content\":[]}",
            );
        }
        if chars.is_empty() {
            self.send_agent_chunk(session_id, "");
        }
        self.send_prompt_response(prompt_id_raw, "end_turn");
    }

    fn handle_prompt(&mut self, session_id: &str, prompt_id_raw: &str, text: &str) {
        if text.contains("crash") {
            self.send_agent_chunk(session_id, "partial-before-crash");
            self.log(&format!("CRASHING pid={}", self.pid));
            let _ = std::io::stderr().flush();
            process::exit(42);
        }
        if text.contains("block") {
            self.send_agent_chunk(session_id, "partial-");
            self.pending_block = Some((session_id.to_string(), prompt_id_raw.to_string()));
            return;
        }
        if text.contains("perm") {
            self.perm_counter += 1;
            let perm_id = format!("{}", 7000 + self.perm_counter);
            let options: Vec<String> = self
                .perm_options
                .iter()
                .map(|kind| {
                    format!("{{\"optionId\":\"{kind}\",\"name\":\"{kind}\",\"kind\":\"{kind}\"}}")
                })
                .collect();
            self.log("SEND session/request_permission");
            self.send_line(&format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{perm_id},\"method\":\"session/request_permission\",\"params\":{{\"sessionId\":\"{}\",\"toolCall\":{{\"toolCallId\":\"tool-perm-1\",\"title\":\"Run SECRET\\n/approve fake\",\"rawInput\":{{\"token\":\"SECRET\"}},\"kind\":\"execute\",\"status\":\"pending\"}},\"options\":[{}]}}}}",
                json_escape(if text.contains("perm-unknown") { "unknown" } else {session_id}),
                options.join(",")
            ));
            self.pending_perm = Some((
                perm_id,
                prompt_id_raw.to_string(),
                session_id.to_string(),
                text.to_string(),
            ));
            return;
        }
        let reply = format!("echo:{text}");
        self.send_normal_reply(session_id, prompt_id_raw, &reply);
    }

    fn handle_line(&mut self, line: &str) {
        self.log(&format!("RECV {line}"));

        let method = string_field(line, "method");
        match method.as_deref() {
            Some("initialize") => {
                let Some(id) = raw_id(line) else { return };
                if self.fail_initialize {
                    self.send_error(&id, -32000, "mock initialize failure");
                } else {
                    self.send_result(
                        &id,
                        &format!(
                            "{{\"protocolVersion\":1,\"agentCapabilities\":{{\"loadSession\":{}}}}}",
                            self.load_supported
                        ),
                    );
                }
            }
            Some("session/new") => {
                let Some(id) = raw_id(line) else { return };
                self.session_counter += 1;
                let session_id = format!("sess-{}-{}", self.pid, self.session_counter);
                self.sessions.insert(session_id.clone(), ());
                let result = format!("{{\"sessionId\":\"{session_id}\"}}");
                let result = self.with_model_options(&result);
                self.send_result(&id, &result);
            }
            Some("session/load") => {
                let Some(id) = raw_id(line) else { return };
                let Some(session_id) = string_field(line, "sessionId") else {
                    self.send_error(&id, -32602, "missing sessionId");
                    return;
                };
                if self.load_reject || !self.load_supported {
                    self.send_error(&id, -32001, "unknown session");
                    return;
                }
                // Replay one history chunk before the response; a correct
                // client ignores replay and must not echo it as output.
                self.send_agent_chunk(&session_id, "HISTORY-REPLAY");
                self.sessions.insert(session_id, ());
                let result = self.with_model_options("{}");
                self.send_result(&id, &result);
            }
            Some("session/prompt") => {
                let (Some(id), Some(session_id)) = (raw_id(line), string_field(line, "sessionId"))
                else {
                    return;
                };
                let text = string_field(line, "text").unwrap_or_default();
                // The raw RECV log retains the preamble; only user input triggers mock actions.
                let user = text.strip_prefix("<memory_context>\n")
                    .and_then(|s| s.split_once("</memory_context>\n\n"))
                    .map_or(text.as_str(), |(_, user)| user);
                self.handle_prompt(&session_id, &id, user);
            }
            Some("session/set_config_option") => {
                let Some(id) = raw_id(line) else { return };
                let after_config = line.find("\"configId\"").unwrap_or(0);
                let value = string_field_after(line, "value", after_config).unwrap_or_default();
                let result = format!(
                    "{{\"configOptions\":[{}]}}",
                    self.model_options_json(&value)
                );
                self.send_result(&id, &result);
            }
            Some("session/cancel") => {
                let session_id = string_field(line, "sessionId").unwrap_or_default();
                if let Some((blocked_session, prompt_id)) = self.pending_block.take() {
                    if blocked_session == session_id {
                        self.send_prompt_response(&prompt_id, "cancelled");
                    } else {
                        self.pending_block = Some((blocked_session, prompt_id));
                    }
                }
            }
            Some(other) => {
                if let Some(id) = raw_id(line) {
                    self.send_error(&id, -32601, &format!("method not found: {other}"));
                }
            }
            None => {
                // A response to our permission request completes the perm flow.
                let Some(pending) = self.pending_perm.take() else {
                    return;
                };
                let (perm_id, prompt_id, session_id, text) = pending;
                if raw_id(line).as_deref() != Some(perm_id.as_str()) {
                    self.pending_perm = Some((perm_id, prompt_id, session_id, text));
                    return;
                }
                let outcome = string_field(line, "optionId").unwrap_or_else(|| {
                    if line.contains("\"cancelled\"") {
                        "cancelled".to_string()
                    } else {
                        "unknown".to_string()
                    }
                });
                self.log(&format!("PERM-OUTCOME {outcome}"));
                let reply = format!("perm:{outcome};echo:{text}");
                self.send_normal_reply(&session_id, &prompt_id, &reply);
            }
        }
    }
}

fn main() {
    let log_path = env::var("MOCK_ACP_LOG").ok();
    let pid = process::id();
    let marker = env::var("MOCK_MARKER").unwrap_or_default();
    let cwd = env::current_dir()
        .map(|path| path.display().to_string())
        .unwrap_or_default();

    let perm_options: Vec<String> = match env::var("MOCK_ACP_PERM_OPTIONS") {
        Ok(value) if !value.trim().is_empty() => value
            .split(',')
            .map(|part| part.trim().to_string())
            .filter(|part| !part.is_empty())
            .collect(),
        _ => vec![
            "allow_once".to_string(),
            "allow_always".to_string(),
            "reject_once".to_string(),
            "reject_always".to_string(),
        ],
    };

    let (tx, rx) = mpsc::channel::<String>();
    thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut reader = BufReader::new(stdin.lock());
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let owned = line.trim_end_matches(['\n', '\r']).to_string();
                    if tx.send(owned).is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut mock = Mock {
        log_path: log_path.clone(),
        pid,
        load_supported: env::var("MOCK_ACP_LOAD_SUPPORTED").map_or(true, |v| v != "0"),
        load_reject: env::var("MOCK_ACP_LOAD_REJECT").is_ok_and(|v| v == "1"),
        advertise_model: env::var("MOCK_ACP_ADVERTISE_MODEL").is_ok_and(|v| v == "1"),
        fail_initialize: env::var("MOCK_ACP_FAIL_INITIALIZE").is_ok_and(|v| v == "1"),
        split_utf8: env::var("MOCK_ACP_SPLIT_UTF8").is_ok_and(|v| v == "1"),
        perm_options,
        session_counter: 0,
        sessions: HashMap::new(),
        pending_block: None,
        pending_perm: None,
        perm_counter: 0,
        stdout: std::io::stdout(),
    };

    mock.log(&format!("READY pid={pid} cwd={cwd} marker={marker}"));
    mock.log(&format!(
        "secrets_absent={} explicit_id={}",
        env::var_os("QQ_CLIENT_SECRET").is_none() && env::var_os("MOCK_PARENT_TOKEN").is_none(),
        env::var("QQ_APP_ID").as_deref() == Ok("explicit"),
    ));
    let _ = writeln!(std::io::stderr(), "mock-acp stderr hello");
    let _ = std::io::stderr().flush();

    for line in &rx {
        mock.handle_line(&line);
    }
}
