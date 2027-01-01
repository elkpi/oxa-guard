# Guard：DeepSeek Harness `REVIEW_POLICY`

## 1. 识别

- 对三种 LLM 路径都解析 system prompt：
  - `openai_chat_completions`：`messages[0].role == "system"`，取 `content` 文本；
  - `openai_responses`：顶层 `instructions` 或 input 里的 system/developer 消息；
  - `anthropic_messages`：顶层 `system`（字符串或 text blocks）。
- 用 IR 归一化后取 system 文本；`system_prefixes = ["REVIEW_POLICY"]`（可配置）且 `trim_start` 后匹配。
- 匹配后，无论 source face 是什么，都按 route 的 `target`（默认 `same`）改写请求。

## 2. 改写

- `model` → `[guards.dsh_review].model`。
- `reasoning` → `[guards.dsh_review].reasoning`（`off` / `low` / `medium` / `high` / `inherit`）。
  - `openai_chat_completions`：设置 `reasoning_effort`；若 `reasoning = "off"` 且模型是 DeepSeek 系，同时设置 `thinking: {"type": "disabled"}`。
  - `openai_responses`：设置 `reasoning.effort`。
  - `anthropic_messages`：设置 `output_config.effort`；`off` 同时设置 `thinking: {"type": "disabled"}`。
- 其余字段原样保留，包括 tool schema、消息顺序、temperature。
- 不做响应注入；dsh 自己解析模型输出的 JSON。

## 3. 响应

- 默认原样透传。
- `restore_response_model = true` 时，把响应中的 `model` 字段改回请求原始 model（非流式顶层；流式 `response.created` / `response.completed` / `message_start.message.model` 等已知位置）。
- 如果不确定响应模型字段位置，保留上游模型；dsh 目前不校验。

## 4. 官方与第三方插件

- 官方 `@deepseek-ai/dsh-experimental-auto-review`：没有独立 reviewer model 配置，必须由网关按 `REVIEW_POLICY` 识别并改写。
- 第三方 dsh-auto-review 插件：可能自带 `reviewer.baseURL` / `model`，这类请求按普通透传处理；如果希望统一走网关，可把插件的 `reviewer.baseURL` 指向网关，再由 route 的 `model` 条件处理。

## 5. 测试要点

- chat / responses / messages 三种 wire 的 system prompt 位置识别。
- `model` 改写后请求 body 其余字段保持不变。
- `reasoning = "off"` 在 DeepSeek 系模型上同时设置 `thinking.disabled`。
- 非 review 请求不被误改。
- 响应 `model` 还原的可选行为。
