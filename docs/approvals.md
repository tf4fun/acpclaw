# ACP 私聊审批

在需要审批的 `[[agents]]` 段中加一行 `permission_mode = "ask"`。同时在对应的 `[channels.weixin]` 或 `[channels.qqbot]` 段显式配置 `allow_from = ["你的通道用户 ID"]`。省略 `permission_mode` 仍为 `auto_approve`，原有 `deny_all` 行为不变。

当常驻 agent 为当前 prompt 发出 `session/request_permission`，并提供 `allow_once` 时，原私聊会收到工具类别和一次性短码。请在同一私聊用原账号单独发送以下一条消息，把 `CODE` 换成收到的短码：

- `/approve CODE`：仅允许本次操作。
- `/deny CODE`：返回 ACP `cancelled`。

短码区分大小写，60 秒有效（含发送时间），仅保存在内存中。无效命令或其他人回复不会消耗短码。即使使用共享会话，审批仍绑定发起消息的通道、私聊和用户。群聊、定时任务、无显式白名单、无单次允许选项、通知发送失败或超时均不放行。停止、回合结束或进程重启后旧码失效。

通知只显示标准工具类别，省略 agent 提供的标题和参数，避免泄露敏感信息或混入伪造指令。无法确认操作时请拒绝。审批仅处理 agent 主动发出的 ACP 权限请求，无法限制 agent 自行执行的操作。
