# Guard：Codex `codex-auto-review`

## 1. 识别

- 只看 `model`：`match.model = ["codex-auto-review"]`，可通过配置追加模型目录里的 `auto_review_model_override` 值。
- 不读 body 语义；不依赖 `guardian` / `auto_review` 等标记。
- 这样即使 Codex 升级 reviewer 请求 body，只要模型名不变就不受影响。
- **M0 实测限制（Codex 0.180.0）**：只有 provider 模型目录广告 `codex-auto-review` 或配置 override 时 reviewer `model` 才是 `codex-auto-review`；无模型目录时 Codex 回退使用主模型 `model`，但请求 body 仍带 `client_metadata.x-openai-subagent = "guardian"`。当前 guard 仍按模型路由，无目录回退场景不会被 `model` 路由命中；若要覆盖需另行评审，不静默改为 body 语义路由。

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
