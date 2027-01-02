# Codex Responses WebSocket

## 1. 范围

oxa-guard 支持 Codex CLI 通过 Responses WebSocket 接入 `/v1/responses`，并在下游 WebSocket 与上游之间提供两种 transport：

- **NativeWs**：上游 `[upstreams.<name>].supports_websockets = true` 且原生握手成功；下游与上游均为 Responses WebSocket。
- **HttpSse**：上游配置 `supports_websockets = false`，或上游对 WS 握手明确返回不支持状态；下游仍保持 WebSocket，网关内部改发 Responses HTTP POST，并把 SSE 或 JSON 响应转换为 Responses WS 事件。

首版仅处理 Responses face（`openai_responses`），不做 WS ↔ HTTP 的跨 face 转换，也不支持 Claude Messages、Chat Completions、Realtime、app-server WebSocket。

## 2. 握手与路由规划

### 2.1 识别

- 请求需同时带 `Upgrade: websocket` 与 `Connection: ... upgrade ...`，且命中 WS route 候选。
- 在读取 HTTP body 前分流，普通 HTTP 请求仍走原有代理 handler。
- 握手阶段没有 JSON body，`model` / `system_prefix` 条件延迟到每条 `response.create` 消息匹配。

### 2.2 ConnectionKey 与静态候选

`WsHandshakePlanner` 按 priority 顺序扫描 route，只使用 `path`、`path_prefix`、`protocol`、`header` 做静态匹配：

1. 保留所有可能被后续 body 命中的候选；遇到不再带 `model` / `system_prefix` 的无条件 route 时，后续 route 不再可达。
2. 每个候选必须是 Responses 同 face，guard 只能是 `codex_review` / `dsh_review` / 无 guard。
3. `rewrite_path` 会参与连接键；`query` 原样参与连接键，但在日志与 Debug 中不输出值。
4. 连接键：

```text
ConnectionKey = upstream 名称 + 有效 rewrite_path + 原始 query
```

5. 所有候选的 ConnectionKey 必须相同；否则返回 `426`，不连接上游。
6. 消息阶段继续用完整 `RouteMatcher` 匹配，并校验实际 route 的 ConnectionKey 与握手计划一致；不一致会拒绝该消息，不得转发。

### 2.3 上游握手与 101 metadata

- 复用 `upstreams.<name>` 的 `base_url`、认证覆盖、`headers`、query 与 header 过滤规则。
- `http` → `ws`，`https` → `wss`；Host、WS key/version 等握手头由客户端库生成，不转发客户端这些握手头的值。
- 首版不协商子协议与压缩扩展。
- 上游 `101` 的端到端响应头（如 `openai-model`、`x-codex-turn-state`、`x-models-etag`、`x-reasoning-included`）会合并到下游 `101`。
- 下游 `x-codex-websocket-max-message-bytes` 取上游声明值与网关 `server.max_body_bytes` 的较小值；上游未声明时使用网关上限。
- 上游返回 `426` / `404` / `405` / `501` 时进入 HttpSse；其他 HTTP 状态（如 401/403/429/500）原样返回下游，不自动改发 HTTP。网络/TLS/超时错误返回网关错误，不降级。
- 下游 `101` 前的认证/网络错误不会触发 HTTP 请求重放。

### 2.4 HttpSse 模式握手

- 当 `supports_websockets = false` 或原生握手明确不支持时，由网关本地接受下游 `101`。
- 不伪造上游 `openai-model`、`x-models-etag`、`x-reasoning-included` 或 `x-codex-turn-state`。
- 下游 `x-codex-websocket-max-message-bytes` 使用网关 `server.max_body_bytes`。
- 当前实现中 `supports_websockets = false` 直接记录为 fallback reason `disabled`；原生不支持状态记录为 `unsupported_status`。

## 3. 消息与 guard

客户端完整 Text 消息解析为 JSON 对象：

- `type = "response.interrupt"`：原样转发到当前上游连接或进入 HttpSse 中断处理，不做 model route。
- `type = "response.create"`：执行完整 `RouteMatcher`，校验 ConnectionKey，再复用现有 `codex_review` / `dsh_review` 改写逻辑和 route 级同 face model patch。
- 未知 `type`、非法 JSON、过小非法结构：返回 with status 的 Responses wrapped error，不转发。
- 无改写时保留原始字节；改写后重新序列化 JSON。
- `generate = false` 预热仍执行 route/guard；在 NativeWs 转发，在 HttpSse 本地模拟（见第 4 节）。

### 3.1 响应 model 还原

- 仅对 `response.created`、`response.in_progress`、`response.completed`、`response.failed`、`response.incomplete` 这些白名单事件中的 `response.model` 做定点 patch。
- 不扫描 artifact 文本、工具参数、错误消息或未知事件。
- 终止事件完成后清除该逻辑请求的还原上下文，下一请求不得继承。
- 终止事件集合固定为：`error`、`response.completed`、`response.failed`、`response.incomplete`。

## 4. NativeWs 连接状态机

- 一条下游 WS 对应一条上游 WS；内部状态只有 `Idle` 与 `Streaming { response }`，不保存历史 transcript，不自动重放请求。
- `Idle` 才接受新的 `response.create`；`Streaming` 中收到第二个 create 以 Close `1008` 关闭。
- 客户端 Text 消息按 `WsMessage` 处理，Binary 以 `1003` 关闭；Ping/Pong 只转发，不改变业务状态。
- 活动流使用 `server.stream_idle_timeout`；只有上游数据消息重置计时，Ping/Pong 不重置。
- 上游终止事件到达并转发后回到 `Idle`。
- 上游发来正常 Close 帧：原样传播给下游并正常结束连接（记 `outcome="ok"`，日志不打印 Close reason）。上游未发 Close 帧直接断开 TCP（无 Close 的 EOF）：视为 transport error，向下游发 Close `1011`，连接记 `outcome="error"`、`errors_total{reason="transport"}` +1，不重放。
- 消息大小受 `server.max_body_bytes` 限制（客户端侧与上游侧一致），超限 Close `1009`；物理分片由 WebSocket 库重组后交给状态机。底层 WS 栈（含下游 axum/tungstenite `Capacity` 错误）上报超限时统一映射为 `MessageTooLarge`，由状态机向客户端与上游两侧发送 Close `1009`（而不是客户端发 1009、上游发 1011），连接记 `outcome="error"`。
- 上游 `101` 后进入 NativeWs；之后再发生错误只传播/关闭，不切换 HttpSse。
- 上游原生 WS TCP 连接关闭 Nagle（`TCP_NODELAY`），与下游 axum 默认一致，避免流式小消息延迟。

## 5. HttpSse 降级与连接状态机

### 5.1 create 动作顺序

`prepare_http_action` 按固定顺序分类：

1. **本地 warmup**：`generate = false` 的 create 不发送 HTTP，直接返回本地 `response.created` 与空 `output` 的 `response.completed`；model 使用客户端原始 model（有 guard 时取 `original_model`），记录 `warmup_emulated`。
2. **全量重试**：带非空 `previous_response_id` 时返回 `previous_response_not_found` wrapped error，不调用上游 HTTP；由 Codex 按 M0 行为去掉 previous ID 后重发完整输入。
3. **字段类型校验与完整请求**：若存在 `generate` 必须是布尔值（非布尔如 `"false"` 字符串返回 `400` wrapped error）；若存在 `previous_response_id` 必须是字符串或 `null`（数字/对象等非字符串非 null 类型返回 `400`，避免增量请求被误当完整请求）。通过校验后移除 envelope 专用字段 `type`、`generate`、`previous_response_id`（包括 `generate: true`、`null` 和空字符串 `previous_response_id`，避免上游 HTTP Responses 拒绝 WS 专有字段）；保留 `store`、`input`、`tools`、`instructions`、`client_metadata` 等字段；构造 HTTP POST，保留 path/query、认证上下文与其他 headers；移除 WS 专用头与 `OpenAI-Beta` 中的 `responses_websockets` token，保留其他 beta token；`stream = true` 时设置 `Accept: text/event-stream`。
4. 请求体超过 `server.max_body_bytes` 返回 `413` 语义 wrapped error。

### 5.2 HTTP 响应转换

- 非 2xx：读取有界 body（读取期间同样响应客户端关闭/shutdown/并发控制），`http_wrapped_error` 保留 HTTP status、结构化 `error` 与白名单头（当前为 `retry-after`）；以协议失败终态结束逻辑请求（`outcome="failed"`）。
- SSE：每个 JSON data 帧转一条 WS Text message；**SSE 解析器累积帧字节数和每条输出 WS 消息 payload 字节数都不得超过 `server.max_body_bytes`**，超限立即取消上游并向客户端发送 Close `1009`、连接以 `MessageTooLarge` 结束（`outcome="error"`），不发送后续终态。
  - `[DONE]` 只允许出现在终止事件后；提前 `[DONE]` 或流结束无终止事件报流错误（发送一次 `error` wrapped 事件并以 `outcome="failed"` 结束逻辑请求，不向客户端追加第二个终态事件）；不伪造 completed。单帧接口在终态后收到非空业务帧返回协议错误；流式传输中一旦某数据块已产出终止事件，同一块内的后续剩余帧不再解析或转发给客户端，统一交由尾部排空处理（保证只产生一个终态）。
- EOF（上游流自然结束且尚未见过终止事件）：先对解析器剩余缓冲区做最后一次解析（处理末尾未带 `\n\n` 的最后一个 SSE 块）——若该块构成合法终止事件，则正常转发这些事件并结束逻辑请求（`outcome` 按终止事件类型）；否则返回 `stream_error` 并以 `failed` 结束逻辑请求。
- 终止后尾部 drain（连接复用）：转发完终止事件后**立即结束逻辑请求计时（`outcome` 按终态类型）**，旧上游流进入有界尾部排空（上限 `server.max_body_bytes`、总等待上限 2 秒）以回收 keep-alive 连接。排空期间**不阻塞控制面**：
  - Ping 立即回 Pong，Pong 忽略；Close/EOF 立即取消剩余排空并结束连接；
  - shutdown 立即取消排空并发送 Close `1001`；
  - 收到 interrupt 立即回 `response.interrupt.failed`（本请求已有终态）；
  - 收到新的 create（上一请求终态已交付客户端）：**立即结束旧尾部排空并直接处理新请求**（旧上游流被取消，不影响客户端时序）。排空耗时绝不计入已结束逻辑请求的 `request_duration_seconds`。
- 非流式 JSON：有界读取 body（`server.max_body_bytes`），读取期间同样响应客户端关闭/shutdown/并发控制；成功响应按上游 `response.status` 生成事件（不伪造 `completed`）：
  - `"completed"` 或缺失：`response.created` → 每个真实 `response.output` item 的 `response.output_item.done`（带 `output_index` 可选）→ `response.completed`（终态，`completed`）；
  - `"failed"`：生成 `response.created`（基于模板）与 **`response.failed`**（携带原 `response` 对象，`error` 字段保留，终态，`failed`），**不发送 `response.completed`**；
  - `"incomplete"`：生成 **`response.incomplete`**（保留 `incomplete_details`，终态）；
  - `"cancelled"`：生成 `response.incomplete`，若上游无 `incomplete_details.reason` 则补 `"cancelled"`；
  - 其他状态（`queued`/`in_progress` 等非终态或未知值）：不发送 `response.completed`，发送 `response.failed`（或协议错误终态）并以 `failed` 结束。
  - body 超限返回 `413` 语义错误并取消上游；body 读取失败返回上游错误。
- metadata：`HttpResponseConverter::metadata_event` 只输出白名单 HTTP 响应头为 `codex.response.metadata`；不包含 Cookie、认证或未知头。
- 首版支持 `codex.response.metadata` 白名单：`x-codex-turn-state`、`x-models-etag`、`x-reasoning-included`、`x-codex-safety-buffering-enabled`、`x-codex-safety-buffering-faster-model`。

### 5.3 串行、取消与中断

- 从收到可转发的 `response.create` 起到请求完全结束，全程处于 **InFlight**（包括：**等待上游响应头阶段**、非 2xx body 读取、非流式 JSON body 读取、SSE 流处理、终止后尾部 drain）。InFlight 期间状态机同时 `select` 上游事件与客户端消息/shutdown/超时：
  - 收到第二个 `response.create`：立即 **Close `1008`** 并取消当前上游请求（drop 未完成的响应头 future 或 body stream）并关闭连接，不再为排队的第二个请求发出上游 POST；
  - 客户端 Close / EOF / 传输错误：立即 drop 上游 future/body 取消传输并结束连接，不在取消后发送 `response.created` 或迟到事件；
  - 收到 shutdown：立即取消并发送 Close `1001`；
  - 响应头/非流式 body 读取超时：使用 `server.stream_idle_timeout`（SSE 同样使用），超时取消上游并结束逻辑请求。
- 活动请求（SSE 阶段且 `response.created` 已到达）收到 `response.interrupt` 且 `response_id` 与当前模板 `response.id` 一致：
  1. 先取消上游 HTTP 传输（不调用 background-only `/cancel`）；
  2. 发送 `response.interrupt.accepted`；
  3. 以当前 `response.created` 的 response 为模板，发送 `response.incomplete`（`status = "incomplete"`、`incomplete_details.reason = "interrupted"`），并应用响应 model patch；
  4. 回到 Idle（`outcome="completed"`）。
- **不匹配的 interrupt 不影响在途请求**：以下情况仅向下游发送 `response.interrupt.failed`（带请求中的 `response_id`），**继续保留并处理当前活动流**，不取消 HTTP、不发送 accepted/incomplete：
  - 客户端 `response_id` 与当前 created 模板的 `response.id` 不一致；
  - 当前请求尚在等响应头/JSON body 等非 SSE 阶段，或 SSE 流尚未收到 `response.created` 模板。
- Idle 状态收到 `response.interrupt` 返回 `response.interrupt.failed`。
- 中断确认只代表网关取消 HTTP 传输，不声明上游已停止服务端计算。

## 6. M0 定形与已知限制

`docs/captures/codex-websocket.md` 记录 Codex CLI 0.180.0 实测结果：

- 路径 `/v1/responses`；握手 `OpenAI-Beta: responses_websockets=2026-02-06`；协议为 Text 消息、JSON `response.create`。
- 预热使用 `generate = false`，guardian 预热位于独立连接并带 `client_metadata.x-openai-subagent = "guardian"`；本地空输出预热响应可被 Codex 接受。
- Reviewer 模型依赖模型目录：目录含 `codex-auto-review` 时为 `codex-auto-review`，否则回退主模型且仍带 guardian metadata；`codex_review` 按 `model` 路由：默认由网关 `codex_catalog_inject` 在模型目录中注入 `codex_catalog_model`（默认 `codex-auto-review`），需 Codex 配置 `model_catalog_url` 指向网关（见 [models.md](models.md)）。仅在 Codex 未拉取到该目录时才回退主模型，此时不命中 `codex_review` 路由；不静默扩展为 body 语义路由。
- `response.interrupt` 在 Codex 0.180.0 中需同时满足：`interrupt_on_cancel` 功能开启（默认关闭）**且当前主模型目录条目 `use_responses_lite = true`**（见 Codex `core/src/session/turn.rs` 的 `can_interrupt` 判定）。任一条件不满足时 Codex 取消会直接关闭 WS 连接而不发 interrupt，网关会按正常断连收尾（`ended` 或 `ok`）并取消上游请求。
- `previous_response_not_found` 在重试预算充足时由 Codex 发起新的 WS 连接并发送完整 input；在 `stream_max_retries = 0` 时可能改走 HTTP POST 做完整重试；网关自身绝不把增量请求直接发往 HTTP 上游。
- 下游 `426` 触发 Codex 整体回退 HTTP；`404/405/501` 与 `401` 在重试预算耗尽后也可能被 Codex 自行回退 HTTP。网关内部只在原生握手阶段对明确不支持状态做 HttpSse 降级。
- JSON 响应转 WS 必须转发真实 `response.output_item.done`，仅 created+completed 会丢失输出。

## 7. 资源、背压与清理

- 接入 `server.max_body_bytes` 作为完整 WS 消息与上游 WS 消息上限；单条超限 Close `1009` 或返回对应错误。
- 不使用无界 channel；连接内直接 `await` 写入形成自然背压；测试用 gated `ScriptedPeer` 验证阻塞期间不预读上游事件。
- 每个连接由一个状态所有者持有；写失败、Close、网络错误、panic 均清理两侧连接。
- `ConnectionTracker` 记录升级连接任务；shutdown 时 `close_all` 通知连接发送 Close `1001`，在 `server.shutdown_grace` 内等待 `wait_empty`，超时 `abort_all`。
- 活动 HTTP 请求在中断/关闭/shutdown 时 drop body，取消传输并释放任务。
- 测试和 M0 临时进程、mock listener、日志目录均在用例结束清理。

## 8. 可观测性与安全

### 8.1 指标

固定有界标签指标（`transport` 取值限定 `native_ws` / `http_sse` / `none`，未知值收敛为 `none`；`outcome` 限定 `ok` / `error` / `rejected`，未知值收敛为 `error`；`reason` 限定 `protocol` / `transport` / `shutdown` / `handshake`，未知值收敛为 `transport`；`route`/`guard` 只取配置中的名称）：

- `oxa_guard_websocket_connections_total{transport,outcome}`（transport: `native_ws` / `http_sse` / `none`；outcome: `ok` / `error` / `rejected`；优雅 shutdown 关闭记 `outcome="ok"`）
- `oxa_guard_websocket_active_connections{transport}`（RAII guard，Drop 递减）
- `oxa_guard_websocket_fallback_total{reason}`（`unsupported_status` / `disabled`）
- `oxa_guard_websocket_full_retry_total`
- `oxa_guard_websocket_warmup_emulated_total`
- `oxa_guard_websocket_interrupt_transport_cancelled_total`
- `oxa_guard_websocket_errors_total{reason}`（`protocol` / `transport` / `shutdown` / `handshake`；`shutdown` 在收到优雅关闭信号关闭 WS 时递增；`handshake` 在路由规划失败、`WebSocketUpgrade` 提取失败、上游握手被拒绝或连接失败时递增）
- `oxa_guard_websocket_request_duration_seconds{transport,route,guard}` histogram：使用 RAII guard 保证每个进入处理的逻辑 `response.create`（含上游连接失败、HTTP 错误、超时、客户端取消、协议失败）在结束时都记录耗时；未完成的 create 被客户端关闭取消时也记录样本并以 `outcome="ended"` 标记（传输 header 前已被并发拒绝的 create 不另起逻辑请求 span）。

不使用 model、session id、thread id、response id 或 header 值作为标签。现有 HTTP 指标 `oxa_guard_requests_total` / `oxa_guard_errors_total` 语义保持不变。

### 8.2 日志

- 连接级 span `websocket_connection`：本地 connection id、`session_id`、`client_ip`、`path`（不含 query）、`upstream`、`transport`。
- 逻辑请求 span `websocket_request`：`transport`、`route`、`guard`；进入时记录 `websocket request started`，结束时**必定**记录 `websocket request completed`（携带 `duration_ms` 和 `outcome` 字段，由 RAII guard 兜底保证不遗留只有 started 的请求日志），`outcome` 取值三选一：
  - `completed`：正常完成——收到并转发 `response.completed`、本地 warmup completed、full retry 协议应答、或 `response.interrupt.accepted` + `incomplete(reason=interrupted)` 完整中断；
  - `failed`：收到了协议终态但属于失败/非中断终止——`response.failed`、非中断原因的 `response.incomplete`、`error` 事件、上游非 2xx 的 wrapped `error`、SSE 流错误 `stream_error`、上游连接失败发出的 `upstream_error`；
  - `ended`：未发出协议终态即结束——超时、客户端 Close/EOF、连接传输错误、shutdown、客户端关闭取消了在途请求。
- 在途请求因超时未产生终态但发送了 `error` 帧时按 `failed` 记录；纯超时被取消且直接关闭连接时按 `ended` 记录。
- 连接结束日志：正常关闭输出 `info` 级 `websocket connection closed`（不附带 Close reason）；异常结束（`run_*_connection` 返回 `Err`）输出 `warn` 级 `websocket connection closed with error`，携带脱敏后的错误描述（不含 payload、认证头、query 或 Close reason）。
- 不记录 body/payload、事件内容、response id、`previous_response_id`、query、密钥、认证头；不记录 model 名。
- WS `session_id` 复用既有提取顺序（含 `session-id` header），不改变 HTTP session 提取；`logging.session_id_prefix` 对 WS 日志同样生效。
- 依赖 `tungstenite` / `tokio_tungstenite` 的 trace 日志在 `logging::init` 中被限制到 `warn`，避免其打印完整握手请求（含 Authorization）。
- 上游 URL、认证值不写入日志或错误消息；`ConnectionKey` Debug 隐藏 query，`WsHandshakePlan` Debug 不输出上游认证字段。空 query（`/v1/responses?`）在握手规划与消息匹配时统一归一化为无 query，避免误报 `route_mismatch`；上游 `base_url` 自带 query 在请求未带 query 时保留（与 HTTP `Proxy` 行为一致）。

## 9. 配置

```toml
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true   # 默认 false
```

- `supports_websockets = true`：原生 WS 优先，明确不支持状态时进入 HttpSse。
- `supports_websockets = false`（默认）：不尝试上游 WS，直接 HttpSse；Codex 仍可使用 WS 连接网关。
- 该字段只影响下游响应 WS 时的上游 transport，不影响普通 HTTP/SSE 请求。
- 完整字段与示例见 [configuration.md](configuration.md)。
