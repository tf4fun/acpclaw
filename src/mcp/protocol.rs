//! Strict arguments: routing, peer and agent always come from the live turn.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    #[default]
    Message,
    Prompt,
}

#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum When {
    Delay {
        after_secs: u64,
    },
    Absolute {
        at: String,
    },
    Daily {
        daily: String,
    },
    Cron {
        cron: String,
        timezone: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Create {
        kind: Kind,
        text: String,
        when: When,
    },
    List {},
    Cancel {
        id: u64,
    },
}

#[derive(Deserialize)]
#[serde(
    tag = "name",
    content = "arguments",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum Tool {
    Schedule(Action),
    SendFile {
        path: String,
        caption: Option<String>,
    },
}

fn tools() -> Value {
    json!({"tools":[
        {"name":"schedule",
         "description":"Manage the sender's private reminders. Only create when the user explicitly asks. For your own suggestion, ask first in your reply. message sends the exact text. prompt asks the agent to act, at most once every 15 minutes for repeating prompts. Use one time expression, an offset is required for RFC 3339.",
         "inputSchema":{
            "type":"object","additionalProperties":false,
            "required":["action"],
            "properties":{
                "action":{"enum":["create","list","cancel"]},
                "kind":{"enum":["message","prompt"]},
                "text":{"type":"string","maxLength":512},
                "id":{"type":"integer","minimum":1},
                "when":{"type":"object","additionalProperties":false,
                    "properties":{
                        "after_secs":{"type":"integer","minimum":1,"maximum":31536000},
                        "at":{"type":"string","format":"date-time"},
                        "daily":{"type":"string","pattern":"^([01][0-9]|2[0-3]):[0-5][0-9]$"},
                        "cron":{"type":"string","description":"Five fields, minute to weekday"},
                        "timezone":{"type":"string","description":"IANA time zone for cron only"}
                    },
                    "oneOf":[{"required":["after_secs"]},{"required":["at"]},{"required":["daily"]},{"required":["cron"]}],
                    "dependentRequired":{"timezone":["cron"]}
                }
            },
            "oneOf":[
                {"properties":{"action":{"const":"create"}},"required":["kind","text","when"]},
                {"properties":{"action":{"const":"list"}}},
                {"properties":{"action":{"const":"cancel"}},"required":["id"]}
            ]
         }},
        {"name":"send_file","description":"Send a file inside the workspace to the current chat immediately, with an optional caption (single line, up to 512 characters, no control characters).",
         "inputSchema":{"type":"object","additionalProperties":false,"required":["path"],"properties":{
             "path":{"type":"string","maxLength":4096},"caption":{"type":"string","maxLength":512}
         }}}
    ]})
}

pub(super) enum Parsed {
    Call(Value, Tool),
    Reply(Value),
    Notification,
}

pub(super) fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn response(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":result})
}

pub(super) fn tool_response(id: Value, result: Result<String, &str>) -> Value {
    let failed = result.is_err();
    let text = result.unwrap_or_else(String::from);
    response(
        id,
        json!({"content":[{"type":"text","text":text}],"isError":failed}),
    )
}

pub(super) fn parse(input: &[u8]) -> Parsed {
    let Ok(request) = serde_json::from_slice::<Value>(input) else {
        return Parsed::Reply(error(Value::Null, -32700, "Parse error"));
    };
    let Some(method) = request["method"]
        .as_str()
        .filter(|_| request["jsonrpc"] == "2.0")
    else {
        return Parsed::Reply(error(Value::Null, -32600, "Invalid Request"));
    };
    // Never execute a call disguised as a notification.
    let Some(id) = request.get("id").cloned() else {
        return Parsed::Notification;
    };
    if !(id.is_string() || id.is_i64() || id.is_u64()) {
        return Parsed::Reply(error(Value::Null, -32600, "Invalid request ID"));
    }
    let result = match method {
        "initialize" => {
            let version = request["params"]["protocolVersion"]
                .as_str()
                .filter(|v| {
                    matches!(
                        *v,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | "2025-11-25"
                    )
                })
                .unwrap_or("2025-11-25");
            json!({"protocolVersion":version,"capabilities":{"tools":{}},
                "serverInfo":{"name":"acpclaw","version":env!("CARGO_PKG_VERSION")}})
        }
        "ping" => json!({}),
        "tools/list" => tools(),
        "tools/call" => {
            let mut params = request["params"].clone();
            if let Some(object) = params.as_object_mut() {
                object.remove("_meta");
            }
            match serde_json::from_value(params) {
                Ok(tool) => return Parsed::Call(id, tool),
                Err(_) => return Parsed::Reply(error(id, -32602, "Invalid tool or arguments")),
            }
        }
        _ => return Parsed::Reply(error(id, -32601, "Method not found")),
    };
    Parsed::Reply(response(id, result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_mcp_requests_never_accept_a_route_or_execute_notifications() {
        let mut cases = crate::test_inputs::Cases(0x4a21_90ef);
        for n in 0..1000 {
            let text = cases.text(&[
                "jsonrpc",
                "tools/call",
                "chat_id",
                "peer_id",
                "\\u0000",
                "😊",
            ]);
            let mut request = json!({"jsonrpc":"2.0","id":cases.next(),"method":"tools/call","params":
                if n%2==0 {json!({"name":"schedule","arguments":{"action":"create","text":text,"kind":"message","when":{"after_secs":1}}})}
                else {json!({"name":"send_file","arguments":{"path":text}})}
            });
            let encode = |v: &Value| serde_json::to_vec(v).unwrap();
            assert!(matches!(parse(&encode(&request)), Parsed::Call(..)));
            let id = request.as_object_mut().unwrap().remove("id").unwrap();
            assert!(matches!(parse(&encode(&request)), Parsed::Notification));
            request["id"] = id.clone();
            let targets = [
                "peer_id", "chat_id", "to", "deliver", "channel", "agent", "userId",
            ];
            let key = targets[cases.below(targets.len())];
            if n % 4 == 2 {
                request["params"]["arguments"]["when"][key] = json!(text);
            } else {
                request["params"]["arguments"][key] = json!(text);
            }
            assert!(
                matches!(parse(&encode(&request)),Parsed::Reply(v) if v["id"]==id && v["error"]["code"]==-32602)
            );
            let mut junk = encode(&request);
            let index = cases.below(junk.len());
            junk[index] = 0xff;
            assert!(matches!(parse(&junk),Parsed::Reply(v) if v["error"]["code"]==-32700));
        }
        let deep = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        assert!(matches!(parse(deep.as_bytes()), Parsed::Reply(_)));
    }

    #[test]
    fn mcp_envelope_and_tool_schema_fail_closed() {
        let make = |args: Value| json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"schedule","arguments":args}});
        for args in [
            json!({"action":"list","chat_id":"else"}),
            json!({"action":"cancel","id":1,"peer_id":"other"}),
            json!({"action":"create","text":"test","kind":"message","when":{"daily":"12:00","after_secs":3}}),
            json!({"action":"create","text":"test","kind":"prompt","when":{"after_secs":0,"timezone":"Asia/Tokyo"}}),
        ] {
            assert!(
                matches!(parse(make(args).to_string().as_bytes()),Parsed::Reply(v) if v["error"]["code"]==-32602)
            );
        }
        let mut valid = make(json!({"action":"list"}));
        assert!(matches!(
            parse(valid.to_string().as_bytes()),
            Parsed::Call(..)
        ));
        valid.as_object_mut().unwrap().remove("id");
        assert!(matches!(
            parse(valid.to_string().as_bytes()),
            Parsed::Notification
        ));
        for input in [
            "{",
            "null",
            "[]",
            r#"{"method":"unknown","id":1,"jsonrpc":"2.0"}"#,
        ] {
            assert!(matches!(parse(input.as_bytes()),Parsed::Reply(v) if v["error"].is_object()));
        }
    }
}
