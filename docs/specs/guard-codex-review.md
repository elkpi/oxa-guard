# Guard：Codex `codex-auto-review`

## 1. 识别

- 只看 `model`：`match.model = ["codex-auto-review"]`，可通过配置追加模型目录里的 `auto_review_model_override` 值。
- 不读 body 语义；不依赖 `guardian` / `auto_review` 等标记。
- 这样即使 Codex 升级 reviewer 请求 body，只要模型名不变就不受影响。
- **模型目录注入（默认开启）**：当 Codex 配置 `model_catalog_url` 指向 oxa-guard 的 `/v1/models`（明文 `http://` `base_url` 下不配置 `model_catalog_url` 时 Codex 不会请求目录）时，oxa-guard 默认通过 `codex_catalog_inject` 在内存中从上游 `/v1/codex/models` 拉取目录并注入 `codex_catalog_model`（默认 `codex-auto-review`），使 reviewer `model` 为 `codex-auto-review` 并命中 `model` 路由，无需本地目录文件或额外服务。
- **无目录时的行为**：如果 Codex 没有拉取到包含 reviewer 模型的目录（例如未配置 `model_catalog_url` 或显式关闭注入），Codex 0.180.0 会回退使用主模型 `model`（仍带 `client_metadata.x-openai-subagent = "guardian"`），此时不会命中 `model` 路由；网关不静默改为 body 语义路由。

## 2. 改写

- `model` → `[guards.codex_review].model`。
- `reasoning.effort` → `[guards.codex_review].reasoning`（默认 `low`）。
- 其余透传；不改 `input`、`tools`、`instructions`。

## 3. 响应

- `restore_response_model = true`（默认）：把 Responses 响应顶层的 `model` 改回请求原始 `model`，避免 Codex 校验失败。
- 流式/WebSocket：patch `response.created` / `response.in_progress` / `response.completed` / `response.failed` / `response.incomplete` 白名单事件中的 `response.model`；未知事件原样转发，避免误改用户内容。WebSocket 响应还原只作用于当前逻辑请求，终止后清除。
- 不做 approve/deny 解析；reviewer 的最终判断由下游模型返回。

## 4. 与 dsh 的区别

- dsh 是官方插件没有 reviewer model 配置，只能按 system prompt 识别。
- Codex 的 reviewer model 是显式的 `codex-auto-review`，所以按模型路由即可。
- Codex 的 `reasoning.effort` 在 Responses 协议的 `reasoning` 对象内；不要与 chat 的 `reasoning_effort` 混淆。

## 5. 测试要点

- `codex-auto-review` 请求被改写，普通 `gpt-*` 请求不受影响。
- `reasoning.effort` 字段位置正确。
- 响应 `model` 还原（非流式 + 流式事件）。
- Codex 0.177.3 实际验证；Codex 0.180.0 的 M0 抓包见 [../captures/codex-websocket.md](../captures/codex-websocket.md)（含模型目录/无目录两种 reviewer 行为）。
- WebSocket 路径覆盖 NativeWs 与 HttpSse：按每条 `response.create` 路由/改写，预热、续接、中断与终止事件不串用 response model；HTTP 降级返回的 `response.created`/`response.output_item.done`/`response.completed` 都按同一白名单 patch。
