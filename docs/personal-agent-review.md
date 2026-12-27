# 单人日用助手评审

> 本文保留评审时的历史观察。当前版本的行为和权限限制见 [0.5 变更说明](../CHANGELOG.md) 和 [设计文档](../DESIGN.md)。

沿用每个 Agent 在独立 `home_dir` 常驻的方式，只用微信和 QQ。不做容器、空闲回收、更多通道或平台化。以下按误发、误操作的风险优先，同风险按日用频率排序；频率是场景估计。源码路径相对 `src/`。

| 风险 / 频率 | 常见场景与现状 | 源码依据 | 可验收建议 |
| --- | --- | --- | --- |
| 高 / 每日 | **部分**：微信、QQ 接续对话。`shared` 共用历史和控制权，`per_chat` 也共用工作区。 | `config.rs` `SessionScope::key`；`router.rs` `channel_allows`、`handle_message` | 个人实例只放行本人；两端轮流发问，回复各回原聊天，陌生人发命令也无响应。 |
| 高 / 常用 | **部分**：收图、回传报告。`MEDIA:` 拼接路径，可能发送工作区外文件。 | `media.rs` `extract`、`read` | 后续可限制回传目录；用测试文件验证目录内可发，绝对路径越界、`..` 和符号链接越界均拒绝。 |
| 高 / 偶发 | **缺失**：手机逐次确认敏感操作。现有权限策略只自动选择允许或拒绝。 | `acp/worker.rs` `choose_permission_option` | 后续若加确认，仅原私聊可批准一次，超时、重放或群聊回复均不能授权。 |
| 中 / 每日 | **已有**：长任务中查进度、叫停、换话题。 | `router.rs` `status_text`、`handle_stop`、`enqueue` | 阻塞首轮再排一轮；`/status` 显示等待数，`/stop` 只取消当前轮，`/new` 按顺序执行。 |
| 中 / 每日 | **部分**：晨报可定时，临时提醒缺少聊天内增删入口。 | `scheduler.rs` `Timing`、`gate`；`router.rs` `parse_command` | 先验收门禁失败不投递、`/jobs` 可查；后续一次性提醒应可撤销，重启不重复发。 |
| 中 / 常用 | **部分**：记偏好、回查旧事。新会话注入记忆，完成轮次写明文日志，无本地聊天检索命令。 | `memory.rs` `preamble`、`append_turn`；`acp/worker.rs` `prompt_inner` | 修改索引后 `/new`，检查首轮含新偏好、续聊不重复注入；按 UTC 日期可找到原文。 |
| 中 / 常用 | **上游 ACP 负责**：联网查资料、操作日历、理解附件内容。桥接层传提示和文件路径。 | `router.rs` `execute_job`；`acp/worker.rs` `prompt_inner` | 用测试日历核对事件时间和数量；禁用日历工具后确认没有新增事件。 |
| 低 / 初次及偶发 | **缺失 → 本轮补齐**：忘记命令，或在 `shared` 下核对本人发送者 ID。 | `router.rs` `parse_command`、`handle_message`；`types.rs` `InboundMessage` | 忙时 `/help` 列命令，`/whoami` 私聊仅回本次发送者 ID，群聊只提示私聊；均不进模型。 |

本轮只实现最后一项。`/whoami` 不能绕过白名单完成首次授权。微信私聊取 `from_user_id`（`channels/weixin.rs`）；QQ 私聊取 `user_openid`，群聊准入使用 `member_openid`（`channels/qqbot.rs` 的 `build_c2c_message`、`build_group_message`）。
