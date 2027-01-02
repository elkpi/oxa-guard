# 路由

## 1. Route 结构

```toml
[[routes]]
name = "string"                 # 唯一
priority = 100                  # 数字越小越先匹配
match = { ... }                 # 匹配条件
action = "passthrough"          # passthrough | guard
guard = "claude_safeguards"     # action=guard 时必填
upstream = "magpie"             # 上游名
source = "auto"                 # auto | anthropic_messages | openai_responses | openai_chat_completions
target = "same"                 # same | 上述 face
rewrite_path = "/v1/models"     # 可选：转发前重写上游 path
model = "gpt-luna"              # 可选：强制改写请求 model
reasoning = "low"               # 可选：改写 reasoning（按 face 映射）
response_model = "preserve"     # preserve | upstream（preserve=把响应 model 改回请求 model）
on_error = "fail"               # fail | passthrough
```

## 2. 匹配条件

`match` 支持：

- `path`：精确路径；
- `path_prefix`：路径前缀；
- `model`：字符串或字符串数组，精确匹配；
- `system_prefix`：字符串或数组，匹配 IR 中 system prompt 的开头（去前导空白后）；
- `header`：header 名 → 值/前缀匹配（大小写不敏感）；
- `protocol`：`anthropic_messages` / `openai_responses` / `openai_chat_completions`，由 path 推断。

匹配顺序：`priority` 升序；同 priority 按配置文件出现顺序。**第一个匹配的 route 生效**，不做多 route 合并。

## 3. 关键匹配规则

- **Claude Code**：`path = "/v1/messages"`，`action = "guard"`，`guard = "claude_safeguards"`。只有 body 含 `safeguards` 才走完整 guard；无 `safeguards` 的普通 Messages 请求按普通透传（仍可被 route 的 model 改写）。
- **dsh 官方 Auto review**：`system_prefix = "REVIEW_POLICY"`，`source = "auto"`，`target = "same"`。三种 face 都匹配；这是唯一需要读 system prompt 的规则。
- **Codex reviewer**：`model = ["codex-auto-review"]`（可加模型目录里的 override 值），`source = "openai_responses"`，`target = "openai_responses"`。按模型路由，不解析 body 语义。
- **Responses WebSocket**：握手阶段没有 body，`WsHandshakePlanner` 只按 `path` / `path_prefix` / `protocol` / `header` 收集所有可达候选；`model` / `system_prefix` 延迟到每条 `response.create`。候选必须是 Responses 同 face，guard 仅允许 `codex_review` / `dsh_review` / 无 guard。所有候选的 ConnectionKey（upstream + 有效 `rewrite_path` + 原始 query）必须一致，否则返回 `426`；消息阶段再做完整 route 匹配并校验 ConnectionKey。详见 [websocket.md](websocket.md)。
- **models**：单独 route，`path_prefix = "/v1/models"`，`action = "passthrough"`，`upstream = "model-catalog"`。Codex 的独立 catalog 可以用路径前缀区分（例如 `/codex/v1/models` + `rewrite_path = "/v1/models"`）。

## 4. 防递归

- 分类器请求由网关内部直接发往 classifier 配置的 `upstream`，**不经过 route 匹配**。
- 内部请求不携带 `safeguards`，也不带 `REVIEW_POLICY`。
- 给内部请求加 `x-oxa-guard-internal: classifier`（仅内部链路；不转发到外部日志），如果配置的上游恰好又是本网关，则拒绝启动或返回错误，避免自我递归。

## 5. 路由示例

```toml
[[routes]]
name = "models-codex"
priority = 5
match = { path_prefix = "/codex/v1/models" }
action = "passthrough"
upstream = "codex-catalog"
rewrite_path = "/v1/models"

[[routes]]
name = "models-default"
priority = 10
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "dsh-review"
priority = 20
match = { system_prefix = "REVIEW_POLICY" }
source = "auto"
target = "same"
action = "guard"
guard = "dsh_review"
upstream = "magpie"

[[routes]]
name = "codex-review"
priority = 30
match = { model = ["codex-auto-review"] }
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "codex_review"
upstream = "magpie"

[[routes]]
name = "claude-main"
priority = 40
match = { path = "/v1/messages" }
source = "anthropic_messages"
target = "anthropic_messages"        # 改成 openai_responses 即启用协议转换
action = "guard"
guard = "claude_safeguards"
upstream = "magpie"
```
