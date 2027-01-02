# Codex Responses WebSocket M0 抓包

- 来源 agent：Codex CLI `0.180.0`（原生二进制）
- 请求路径：`/v1/responses`（provider base URL `http://127.0.0.1:<port>/v1`）
- 采集方式：sandbox HOME/CODEX_HOME + 本地脚本化 WebSocket/HTTP 探针；使用固定测试 token，不复用用户凭据
- 脱敏项：不保留 `Authorization`、`Cookie`、`x-api-key`、token、session/thread UUID、完整 prompt、用户路径、完整 query；输入消息只保留结构、类型和长度
- 原始抓包：仅作为临时工件保存在仓库外，校验后不提交

## 结论摘要

1. Codex 0.180.0 的连接路径是 `/v1/responses`，握手头 `OpenAI-Beta: responses_websockets=2026-02-06`，客户端会提供 `permessage-deflate` 扩展；探针不接受扩展时仍可正常通信。
2. 客户端数据消息为 Text JSON；顶层 `type: "response.create"`。普通请求包含 `stream: true`、`store: false`、`model`、`input`、`tools`、`reasoning` 等字段。
3. 服务端 `101` 可携带并回传 `openai-model`、`x-models-etag`、`x-reasoning-included`、`x-codex-turn-state`、`x-codex-websocket-max-message-bytes`；Codex 0.180.0 接受这些头。
4. 预热使用 `response.create` + `generate: false`。不同运行中观察到主请求预热和 guardian 预热；guardian 预热位于独立连接并带 `client_metadata.x-openai-subagent = "guardian"`。本地返回 `response.created` + 空输出 `response.completed` 可被 Codex 接受。
5. 续接请求带 `previous_response_id`，后续 `input` 可能是增量或工具结果。
6. **Reviewer 模型取决于模型目录**：
   - provider 提供含 `codex-auto-review` 的模型目录时，reviewer 请求 `model = "codex-auto-review"`，`reasoning.effort = "low"`，`client_metadata.x-openai-subagent = "guardian"`。
   - 无模型目录（bundled 回退）时，reviewer 请求 `model` 回退为主模型（本例 `gpt-6.3-astra`），但 `client_metadata.x-openai-subagent = "guardian"` 仍存在。
   - 当前 guard 方案的 `model = ["codex-auto-review"]` 路由仅在模型目录广告或配置 override 时命中；无目录回退需要单独评审，不在本次 M0 中扩展为 body 语义路由。
7. 中断事件需启用 Codex 功能 `interrupt_on_cancel`（0.180.0 默认关闭）。启用后客户端发送：
   `{"type":"response.interrupt","response_id":"...","mode":"discard_partial_items"}`
   服务端返回 `response.interrupt.accepted` 和 `response.incomplete`（`incomplete_details.reason = "interrupted"`）后，Codex 未产生 agent 成功消息。
8. 对 `previous_response_id` 返回 wrapped error `{"type":"error","status":404,"error":{"code":"previous_response_not_found",...}}`：
   - 默认 `stream_max_retries = 5` 时，Codex 重新建立 WS 连接并发送不带 `previous_response_id` 的完整请求；
   - `stream_max_retries = 0` 时，Codex 可能改用 HTTP `POST /v1/responses` 做完整重试；网关必须保证增量请求不直接发往 HTTP 上游。
9. JSON 响应转 WS 时，仅发送 `response.created` + `response.completed` 会丢失输出；必须对真实 `response.output` 中的每个 item 发送 `response.output_item.done`，再发送 `response.completed`。不生成虚假 delta。
10. 下游 `426` 可直接触发 Codex 回退 HTTP。`404/405/501` 在 `stream_max_retries = 0` 时回退 HTTP；`404` 在默认重试下先进行多次 WS 重试（观察到 7 次握手尝试）再回退 HTTP。`401` 在重试预算耗尽后也可能被 Codex 自身回退 HTTP；网关内部不得把认证错误当作 WS 不支持而重试 HTTP。
11. 本机 `127.0.0.1:3425` 上游的 `/v1/responses` 与 `/responses` 均返回 `101`；真实 Codex 经该原生 WS 上游使用 `group/gpt-luna` 完成了一次请求并返回 agent 消息。

## 分块结果

| 分块 | 内容 | 校验结果 |
|---|---|---|
| C01 | 握手与主请求 | verified：`101` + 5 类响应头；`OpenAI-Beta: responses_websockets=2026-02-06`；主请求为 `response.create` |
| C02 | Reviewer | verified：有目录时 `codex-auto-review` + `low`；无目录时回退主模型；均带 `x-openai-subagent = guardian` |
| C03 | 预热与续接 | verified：`generate = false` 预热；后续请求带 `previous_response_id` |
| C04 | 原生中断 | verified：`interrupt mode = discard_partial_items`；终止为 `response.incomplete(reason=interrupted)` |
| C05 | 原生上游 | verified：本机上游 WS 握手 `101`；真实 Codex WS 请求成功 |
| C06 | HttpSse 全链路 | verified：本地 `101`、本地预热、全量重试、SSE→WS、JSON→WS（含真实 output item）、wrapped error、中断 |
| C07 | 错误、Close、426 | verified：`426` 回退；`401/404/405/501` 行为已记录；`101` 后 Close 未发送 `response.create` |
| C08 | 并发与分片 | verified：未观察到并发 `response.create`；1.09 MB 请求被拆为 1 MiB + 续帧并重组；1.20 MB 服务端响应被分片并被 Codex 接受 |

## 协议定形摘要

### 握手

- 请求：`GET /v1/responses`，`Upgrade: websocket`，`Connection: Upgrade`，`Sec-WebSocket-Version: 13`。
- `OpenAI-Beta`：`responses_websockets=2026-02-06`。
- 客户端提供 `sec-websocket-extensions`；探针不选择扩展，仍可正常完成会话。
- 服务端 `101` 示例（脱敏）：
  - `openai-model: gpt-test`
  - `x-models-etag: "m0-etag"`
  - `x-reasoning-included: true`
  - `x-codex-turn-state: m0-turn-state`
  - `x-codex-websocket-max-message-bytes: 8388608`

### 消息

- 客户端普通请求：JSON 对象，`type = "response.create"`，包含 `stream`、`store`、`model`、`input`、`tools`、`tool_choice`、`parallel_tool_calls`、`reasoning`、`client_metadata` 等。
- 客户端中断：`type = "response.interrupt"`，含 `response_id` 和 `mode = "discard_partial_items"`。
- 客户端物理分片：大请求首帧 opcode 1、后续帧 opcode 0；探针按完整 Text message 重组后解析。
- 服务端预热响应：`response.created` + `response.completed`，`output: []`。
- 服务端普通响应：`response.created`、`response.output_item.done`、`response.completed`。
- 服务端错误：`type = "error"` + `status` + `error`（可带 `headers`）。
- 中断：`response.interrupt.accepted` + `response.incomplete`（`incomplete_details.reason = "interrupted"`）。

## 未决/设计约束

- `model = ["codex-auto-review"]` 路由依赖模型目录广告或配置 override；无目录时 Codex 回退主模型。若需覆盖无目录部署，应另行评审基于受控 metadata 的识别方案，不在本计划中静默扩展。
- `interrupt_on_cancel` 是 Codex 0.180.0 的非默认功能；未启用时 Codex 在取消时可能直接关闭连接而不发送 `response.interrupt`。网关应同时接受两种行为。
- `stream_max_retries` 会影响 Codex 在 `previous_response_not_found`、握手失败和 Close 后立即切 HTTP 还是先重试 WS。网关内部的原生→HTTP 降级必须在任何模型请求发送前完成，不能依赖 Codex 的重试预算。
- M0 仅确认协议与工件边界；上述无目录 reviewer 回退和 JSON output item 要求需在实施任务中按测试固定，不改变已批准的“仅同 face、不读 body 语义、不保存 transcript”范围。
