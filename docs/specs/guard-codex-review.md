# Guard：Codex `codex-auto-review`

## 1. 识别

- 只看 `model`：`match.model = ["codex-auto-review"]`，可通过配置追加模型目录里的 `auto_review_model_override` 值。
- 不读 body 语义；不依赖 `guardian` / `auto_review` 等标记。
- 这样即使 Codex 升级 reviewer 请求 body，只要模型名不变就不受影响。

## 2. 改写

- `model` → `[guards.codex_review].model`。
- `reasoning.effort` → `[guards.codex_review].reasoning`（默认 `low`）。
- 其余透传；不改 `input`、`tools`、`instructions`。

## 3. 响应

- `restore_response_model = true`（默认）：把 Responses 响应顶层的 `model` 改回请求原始 `model`，避免 Codex 校验失败。
- 流式：patch `response.created` / `response.completed` / `response.in_progress` 等事件中 `response.model`；实现为通用 JSON 路径替换器（只在这些已知事件上生效，避免误改用户内容）。
- 不做 approve/deny 解析；reviewer 的最终判断由下游模型返回。

## 4. 与 dsh 的区别

- dsh 是官方插件没有 reviewer model 配置，只能按 system prompt 识别。
- Codex 的 reviewer model 是显式的 `codex-auto-review`，所以按模型路由即可。
- Codex 的 `reasoning.effort` 在 Responses 协议的 `reasoning` 对象内；不要与 chat 的 `reasoning_effort` 混淆。

## 5. 测试要点

- `codex-auto-review` 请求被改写，普通 `gpt-*` 请求不受影响。
- `reasoning.effort` 字段位置正确。
- 响应 `model` 还原（非流式 + 流式事件）。
- Codex 0.177.3 实际验证。
