# IM Protocol Reference (Verified Wire Formats)

This document captures the exact, verified wire formats for the two supported IM channels so implementations do not guess endpoints or JSON fields.

---

## 1. Weixin / WeChat (Tencent iLink Bot API)

- **Base URL**: `https://ilinkai.weixin.qq.com`
- **Common Constants**:
  - `ILINK_APP_ID = "bot"`
  - `CHANNEL_VERSION = "2.2.0"`
  - `ILINK_APP_CLIENT_VERSION = (2 << 16) | (2 << 8) | 0` (`131584`)
  - `MSG_TYPE_BOT = 2`, `MSG_STATE_FINISH = 2`, `ITEM_TEXT = 1`
- **Common POST Headers**:
  - `Content-Type: application/json`
  - `AuthorizationType: ilink_bot_token`
  - `iLink-App-Id: bot`
  - `iLink-App-ClientVersion: 131584`
  - `X-WECHAT-UIN: <base64(decimal_string_of_random_u32)>`
  - `Authorization: Bearer <token>` (when authenticated)
- **Common POST Body Wrapper**: Every POST JSON payload includes `"base_info": {"channel_version": "2.2.0"}`.

### 1.1 QR Login (`acpclaw weixin-login`)
1. `GET /ilink/bot/get_bot_qrcode?bot_type=3` (with `iLink-App-Id` and `iLink-App-ClientVersion` headers; see Tencent's `@tencent-weixin/openclaw-weixin` 2.1.10 GET flow)
   - Response contains `qrcode` (ticket) and `qrcode_img_content` (URL to encode as QR).
2. Poll `GET /ilink/bot/get_qrcode_status?qrcode=<ticket>` (timeout ~35s)
   - Status values: `wait`, `scaned`, `expired`, `confirmed`.
   - On `confirmed`: returns `bot_token`, `ilink_bot_id` (account_id), `ilink_user_id`, optional `baseurl`.

### 1.2 Inbound Long-Poll (`POST /ilink/bot/getupdates`)
- Timeout: ~35 seconds (timeout is normal → treat as empty update and keep previous `sync_buf`).
- Request:
  ```json
  {
    "get_updates_buf": "<persisted sync_buf or empty string>",
    "base_info": {"channel_version": "2.2.0"}
  }
  ```
- Response:
  ```json
  {
    "ret": 0,
    "get_updates_buf": "<new sync_buf>",
    "msgs": [
      {
        "message_id": "...",
        "from_user_id": "o9cq...@im.wechat",
        "to_user_id": "...",
        "msg_type": 1,
        "context_token": "...",
        "item_list": [
          {"type": 1, "text_item": {"text": "hello"}}
        ]
      }
    ]
  }
  ```
- Ignore bot-echo/non-user messages (`message_type == 2` or empty `from_user_id`). Extract text from `item_list` entries with `type == 1` (`text_item.text`).
- Persist `get_updates_buf` and `context_token` per `from_user_id` to disk (`0600`).

### 1.3 Outbound Text Reply (`POST /ilink/bot/sendmessage`)
- Request:
  ```json
  {
    "msg": {
      "from_user_id": "",
      "to_user_id": "<peer_id>",
      "client_id": "<unique_uuid>",
      "message_type": 2,
      "message_state": 2,
      "context_token": "<latest context_token for peer, omit if none>",
      "item_list": [
        {"type": 1, "text_item": {"text": "reply text"}}
      ]
    },
    "base_info": {"channel_version": "2.2.0"}
  }
  ```
- `[channels.weixin] markdown_mode = "strip"` (default) converts Markdown
  to plain text after `MEDIA:` extraction and before splitting into 2,000-character
  chunks. `"raw"` keeps the original text. Both use the same type 1 text item.
- Error handling:
  - `ret == 0` (and `errcode` absent or `0`) → success.
  - Stale session: `ret` or `errcode` is `-14`, OR (`-2` with `errmsg`/`msg` matching `"prepare failed"` or `"unknown error"`). Retry **once** without `context_token`. If still failing, log error and do not infinite-retry.
  - Real rate limit (`-2` with other message): backoff and retry bounded times.

### 1.4 Typing and proactive messages (v0.2)

Use the same authenticated POST headers as `sendmessage`. On a cache miss,
`POST /ilink/bot/getconfig` with:

```json
{"ilink_user_id":"<peer_id>","context_token":"<context_token>","base_info":{"channel_version":"2.2.0"}}
```

Cache the returned `typing_ticket` in memory per peer. `POST /ilink/bot/sendtyping`:

```json
{"ilink_user_id":"<peer_id>","typing_ticket":"<ticket>","status":1,"base_info":{"channel_version":"2.2.0"}}
```

Status `1` starts typing, `2` stops it (including cancellation and errors).
Failures are debug-only; rejected tickets are discarded. Scheduled sends
use `sendmessage` with the saved peer context token when available.

---

### 1.5 Media (v0.3)

In `getupdates`, types 2/3/4/5 carry `image_item`, `voice_item`, `file_item`
and `video_item` respectively. GET `media.full_url` or
`{cdn_base_url}/download?encrypted_query_param={encoded media.encrypt_query_param}`.
The default CDN base is `https://novac2c.cdn.weixin.qq.com/c2c`.
Decrypt AES-128-ECB with PKCS#7 padding using `image_item.aeskey` (hex)
first, otherwise `media.aes_key` (base64 of 16 bytes or 32 hex characters).
Keep the original bytes when no key is supplied.

For each outbound file:

1. POST `/ilink/bot/getuploadurl` with `base_info`, random 16-byte hex
   `filekey`, `to_user_id`, `media_type` (1 image, 2 video, 3 file),
   `rawsize`, lowercase hex `rawfilemd5`, padded `filesize` (always add
   1–16 bytes), `no_need_thumb: true` and a fresh 16-byte hex `aeskey`.
2. POST the encrypted bytes as `application/octet-stream` to `upload_full_url`
   or `{cdn_base_url}/upload?encrypted_query_param={encoded upload_param}&filekey={filekey}`.
   CDN requests omit the bot authorization header.
3. Send one item via §1.3, reusing the upload on stale-token retry.
   Its `media` contains `encrypt_type: 1`, `encrypt_query_param` from
   `x-encrypted-param` and `aes_key` **base64 of the 32 lowercase ASCII hex
   characters**. Type 2 `image_item.mid_size` and type 5 `video_item.video_size`
   count ciphertext bytes; video also includes `play_length: 0` and
   `video_md5` of the plaintext. Type 4 `file_item` carries `file_name`
   and `len` (decimal plaintext size as a string).

## 2. QQ Bot (Tencent Official QQ Bot API v2)

- **Token Endpoint**: `POST https://bots.qq.com/app/getAppAccessToken`
  - Body: `{"appId": "<app_id>", "clientSecret": "<client_secret>"}`
  - Response: `{"access_token": "...", "expires_in": "7200"}` (note: `expires_in` may be string or int).
  - Refresh proactively when `< 120s` remaining.
- **API Base**: `https://api.sgroup.qq.com`
- **Auth Header**: `Authorization: QQBot <access_token>`

### 2.1 WebSocket Gateway
1. `GET https://api.sgroup.qq.com/gateway` (with `Authorization: QQBot <token>`) → `{"url": "wss://..."}`.
2. Connect WebSocket:
   - Receive `op: 10` (Hello): `d.heartbeat_interval` (ms). Start periodic heartbeat `{"op": 1, "d": <last_seq or null>}`.
   - Send `op: 2` (Identify) if no session, else `op: 6` (Resume):
     ```json
     {
       "op": 2,
       "d": {
         "token": "QQBot <access_token>",
         "intents": 1174409216,
         "shard": [0, 1],
         "properties": {"$os": "linux", "$browser": "acpclaw", "$device": "acpclaw"}
       }
     }
     ```
     *(Note: `(1 << 25) | (1 << 30) | (1 << 12) | (1 << 26) = 1174409216` covers `GROUP_AND_C2C_EVENT`, `PUBLIC_GUILD_MESSAGES`, `DIRECT_MESSAGE`, `INTERACTION`. For minimal DM + Group @bot, `(1 << 25)` is `33554432`.)*
    - [Resume](https://bot.q.qq.com/wiki/develop/api-v2/dev-prepare/interface-framework/event-emit.html): `{"op":6,"d":{"token":"QQBot <access_token>","session_id":"<session_id>","seq":42}}` using the last dispatch sequence.
    - Receive `op: 0` (Dispatch) with `s` (update `last_seq`), `t` (event type), `d` (payload):
     - `READY`: save `d.session_id`.
     - `C2C_MESSAGE_CREATE`: DM message. `d.id` (msg_id), `d.content`, `d.author.user_openid` (peer_id & chat_id).
     - `GROUP_AT_MESSAGE_CREATE`: Group @mention. `d.id` (msg_id), `d.content` (trim leading whitespace/mention), `d.group_openid` (chat_id), `d.author.member_openid` (peer_id).
   - Receive `op: 7` (Reconnect) or `op: 9` (Invalid Session): reconnect (clear `session_id` on `op: 9`).
   - Receive `op: 11`: Heartbeat ACK.

### 2.2 Outbound Text Reply
- **DM (`C2C`)**: `POST https://api.sgroup.qq.com/v2/users/{user_openid}/messages`
- **Group**: `POST https://api.sgroup.qq.com/v2/groups/{group_openid}/messages`
- Body:
  ```json
  {
    "content": "reply text",
    "msg_type": 0,
    "msg_id": "<inbound msg_id>",
    "msg_seq": 1
  }
  ```
- Increment `msg_seq` (`1, 2, 3...`) for each chunk replying to the same `msg_id`. Max chunk length ~4000 chars.
- `[channels.qqbot] markdown_mode = "strip"` (default) renders plain text
  after `MEDIA:` extraction and before chunking. `"raw"` keeps Markdown
  unchanged. Both use `msg_type: 0`.
- `"native"` sends Markdown to the same endpoint:
  ```json
  {"msg_type":2,"markdown":{"content":"**hello**"},"msg_id":"<inbound msg_id>","msg_seq":1}
  ```
  On HTTP failure or a nonzero QQ `code`, retry once with stripped text
  and `msg_type: 0`, keeping the same `msg_id` and `msg_seq`.
- Scheduled sends use the configured mode, omitting `msg_id` and `msg_seq`.

### 2.3 DM typing (v0.2)

For a DM with an inbound message ID, send a best-effort
`POST /v2/users/{user_openid}/messages` with normal QQ Bot authorization:

```json
{"msg_type":6,"msg_id":"<inbound msg_id>","input_notify":{"input_type":1,"input_second":60}}
```

Send only at prompt start. There is no group, proactive or stop notification.

### 2.4 Rich media (v0.3)

Both message dispatches accept `d.attachments[]` with `url`, `filename`
and `content_type`, even without text after mention stripping. Prefix `//`
URLs with `https:` and download without QQ authorization.

Using the same authenticated DM or group prefix as §2.2, POST `/files` with
`file_type` (1 image, 2 video, 3 SILK/AMR, 4 file), `srv_send_msg: false`,
base64 `file_data` and, for type 4, `file_name`. Read `file_info` or
`data.file_info`, then POST `/messages`:

```json
{"msg_type":7,"media":{"file_info":"<opaque value>"},"msg_id":"<inbound id>","msg_seq":2}
```

Continue `msg_seq` after text chunks. Scheduled sends omit both reply fields.

On both channels, admitted attachments land in `<agent.home_dir>/.inbox/`
and the ACP prompt includes their absolute paths and MIME types. Standalone
`MEDIA:/path` lines in completed agent replies are removed before chunking;
files follow the text in directive order. Relative paths resolve from
`home_dir`. The plaintext limit is 25 MiB per file.
