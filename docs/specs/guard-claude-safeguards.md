# Guard：Claude Code `safeguards`

## 1. 识别

- 只对 `POST /v1/messages` 且 body 顶层 `safeguards` 为非空数组、其中含 `type = "dangerous_tool_use"` 的请求生效。
- 提取 `safeguards[0].classifier_context`（原样 JSON）。
- 如果 route 配置 `strip_safeguards = true`（默认），从上游请求 body 删除 `safeguards`；并根据 `strip_beta_header` 删除 `anthropic-beta` 中的 `dangerous-tool-use-2026-09-03`（保留其他 beta）。
- 如果下游是真正的 Anthropic API 且由它自己做 review，则 route 用 `action = "passthrough"`，不进 guard。

## 2. 收集 tool_use

- 非流式：`decode_response_json` 得到 `IrResponse`，遍历 content blocks 取 `tool_use`（id / name / input）。
- 流式：用 `StreamDecoder::feed_json` 处理每个 SSE `data` 帧，收集 `Event` 中的 tool_use；同时记录 block start/stop，保证 input 聚合完整。
- 如果没有 tool_use：不调用分类器，直接按原样放行。
- 如果响应本身已含 `safeguard_results`（下游已经回答）：原样透传，不重复注入。

## 3. 分类器调用

分类器是网关内部的独立 HTTP 请求：

- `upstream` / `face` / `model` / `timeout` 来自 `[classifiers.<name>]`；
- 用 `face` 对应的编码器构造请求（默认 `anthropic_messages`）；
- `stream = false`、`temperature = 0`；
- system prompt：默认使用内置策略 `DEFAULT_CLASSIFIER_POLICY`；可通过 `[classifiers.<name>]` 的 `policy`（内联）或 `policy_file`（文件）替换，二者互斥；user message 中的 `output_schema` 约束保持不变；
  - 自定义策略仍须返回 `{"tool_uses":{"<id>":{"outcome":"not_flagged"|"flagged","reason":"..."}}}`；不匹配时解析失败，按 `fail_closed` 映射为 `unavailable`；
- user message：JSON 对象，包含：
  - `classifier_context`（原样）；
  - `transcript`：按预算裁剪的消息列表（user/assistant/tool_result，保留角色和工具名；工具结果截断到 `tool_result_max_chars`，每条消息截断到 `entry_max_chars`）；
  - `tool_uses`：待判定的 `{id, name, input}` 数组；
  - `output_schema`：要求返回 `{"tool_uses": {"<id>": {"outcome": "not_flagged" | "flagged", "reason": "..."}}}`。
- 认证：`auth = "inherit"` 时复制入站 `Authorization` / `x-api-key`；也支持 `auth = "none"` 和 `auth = "config"`（使用所引用 `upstreams.<name>` 的 `api_key` / `headers`）。
- 会话关联：分类器请求携带来源请求的会话 id，便于下游（如 Magpie）把安全审核调用归到同一会话：
  - 优先从入站请求 header 提取：`X-Magpie-Session` 优先，其次 agent 原生会话 header（与 Magpie `sessionOf` 一致：`x-opencode-session`、`x-session-affinity`、`x-session-id`、`session_id`、`session-id`、`x-claude-code-session-id`、`x-conversation-id`、`x-deepseek-harness-session-id`、`agent-session-id`、`x-mavis-session-id`、`x-grok-session-id`、`x-magpie-claude-session`）；入站存在的会话 header 原样复制到分类器请求，与 `auth` 模式无关；已通过 `[upstreams.<name>.headers]` 显式配置的同名 header 优先。
  - 入站无会话 header 时，从 Claude `/v1/messages` body 的 `metadata.user_id` 兜底解析，兼容两种 Claude Code 格式：2.x 的 JSON 字符串形式（取 `session_id`）和 1.x 的 `user_<hash>_account_<uuid>_session_<uuid>` 形式（取 `_session_` 之后部分）；仅在解析成功且通过校验时，在分类器请求设置 `x-claude-code-session-id: <id>`。
  - 校验：trim 后非空、长度 ≤ 128 字节、不含控制字符、可作为合法 header 值，否则忽略。
  - 不携带完整 `metadata`，不生成随机会话 id；入站无会话信息时行为不变。
  - 同一套提取逻辑也用于请求日志的 `session_id` 字段（`X-Magpie-Session` → agent 会话 header → `metadata.user_id` 兜底），便于按会话检索日志；日志展示可通过 `logging.session_id_prefix` 加前缀（见 [configuration.md](configuration.md)），分类器侧仍使用原始会话 id。
- 不重试；超时即失败。

## 4. 结果映射

- `outcome = "not_flagged"` → `{ "type": "evaluated", "outcome": "not_flagged" }`
- `outcome = "flagged"` → `{ "type": "evaluated", "outcome": "flagged" }`
- 缺失 / 非法 / 超时 / 解析失败 → `{ "type": "unavailable", "reason": "timeout" | "truncated" | "error" }`
- 每个 tool_use id 必须都有条目；缺失即 `unavailable`。
- `safeguard_results` 的 `type` 固定为 `dangerous_tool_use`。

## 5. 注入

- 非流式：在响应 JSON 顶层加 `safeguard_results`。
- 流式：
  - 扣住**最后一个** `message_delta` 事件和其后的 `message_stop`（以及中间的心跳/注释按原样顺序保留）；
  - 分类完成后，解析 `message_delta` 的 `data` JSON，在 `delta.safeguard_results` 写入结果；
  - 重新编码该帧（保留原 `event:` 名），然后按原顺序发送 `message_delta` 和 `message_stop`；
  - 如果上游在 `message_delta` 前发送 `error` 事件，直接透传，不注入。
- 超时/失败：仍返回主响应，但每个 tool_use 为 `unavailable`；不把失败变成 HTTP 502。

## 6. 预算

- `max_input_chars = 24000`：分类器输入总预算（字符）。
- `entry_max_chars = 2000`：单条消息截断。
- `tool_result_max_chars = 500`：单条工具结果截断。
- 默认值可在 `[classifiers.default]` 覆盖；预算超限时按从旧到新丢弃/截断，但保留 `classifier_context` 和待判定 `tool_uses`。

## 7. 测试要点

- 非流式：顶层注入位置、`safeguard_results` 形状。
- 流式：最后一个 `message_delta` 扣帧、`message_stop` 顺序、多工具 id。
- 分类器超时/非法 JSON/缺 id → `unavailable`。
- 下游已带 `safeguard_results` → 不重复注入。
- 无 `safeguards` 的普通 Messages 请求 → 完全透传。
