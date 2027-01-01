# 配置参考

## 1. 完整示例

```toml
[server]
listen = "127.0.0.1:3426"
max_body_bytes = 33554432            # 32 MiB；超过的 guarded 请求返回 413
upstream_connect_timeout = "10s"
upstream_read_timeout = "10m"
stream_idle_timeout = "10m"
shutdown_grace = "10s"

[logging]
level = "info"
format = "text"                      # text | json
log_request_bodies = false           # 默认 false；即使 true 也脱敏
log_response_bodies = false

[metrics]
enabled = true
path = "/metrics"

[upstreams.magpie]
base_url = "http://192.168.6.16:3425"

[upstreams.codex-catalog]
base_url = "http://192.168.6.16:8317"

[classifiers.default]
upstream = "magpie"
face = "anthropic_messages"          # anthropic_messages | openai_chat_completions | openai_responses
model = "gpt-luna"
temperature = 0.0
timeout = "30s"
max_input_chars = 24000
entry_max_chars = 2000
tool_result_max_chars = 500
fail_closed = true
auth = "inherit"                     # inherit | none | config

[guards.claude_safeguards]
classifier = "default"
strip_safeguards = true
strip_beta_header = true

[guards.dsh_review]
model = "deepseek-v4-flash"
reasoning = "off"                    # off | low | medium | high | inherit
restore_response_model = true
on_error = "fail"

[guards.codex_review]
model = "gpt-luna"
reasoning = "low"
restore_response_model = true
on_error = "fail"

# 路由按 priority 升序匹配，第一个命中生效。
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

[[routes]]
name = "codex-main"
priority = 50
match = { path_prefix = "/v1/responses" }
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "chat-main"
priority = 60
match = { path_prefix = "/v1/chat/completions" }
source = "openai_chat_completions"
target = "openai_chat_completions"
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "catch-all"
priority = 999
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
```

## 2. 字段说明

### `[server]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `listen` | `127.0.0.1:3426` | 监听地址；默认只监听 loopback |
| `max_body_bytes` | 32 MiB | guarded 请求 body 上限，超过返回 413 |
| `upstream_connect_timeout` | `10s` | 上游连接超时 |
| `upstream_read_timeout` | `10m` | 上游响应头/读超时 |
| `stream_idle_timeout` | `10m` | SSE 两个 chunk 之间的最大间隔 |
| `shutdown_grace` | `10s` | 退出时等待在途请求的时间 |

### `[logging]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `level` | `info` | `trace` / `debug` / `info` / `warn` / `error` |
| `format` | `text` | `text` / `json` |
| `log_request_bodies` | `false` | 默认关闭；即使开启也会脱敏 |
| `log_response_bodies` | `false` | 默认关闭；即使开启也会脱敏 |

### `[classifiers.<name>]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `upstream` | 必填 | 引用 `[upstreams.*]` |
| `face` | `anthropic_messages` | 分类器请求协议 |
| `model` | 必填 | 具体模型名，如 `gpt-luna` |
| `temperature` | `0.0` | 分类器采样温度 |
| `timeout` | `30s` | 分类器调用超时 |
| `max_input_chars` | `24000` | 分类器输入总预算 |
| `entry_max_chars` | `2000` | 单条消息截断 |
| `tool_result_max_chars` | `500` | 单条工具结果截断 |
| `fail_closed` | `true` | 失败时是否按 `unavailable` 处理 |
| `auth` | `inherit` | `inherit` / `none` / `config` |
| `policy` | 内置策略 | 内联分类器 system prompt；与 `policy_file` 互斥 |
| `policy_file` | — | 分类器 system prompt 文件；相对路径按配置文件所在目录解析；与 `policy` 互斥 |

`policy` 与 `policy_file` 二选一，都不设置时使用内置策略（`DEFAULT_CLASSIFIER_POLICY`）。策略文件在启动时读取一次，修改后需要重启服务（当前无热加载）。自定义策略仍须遵守固定输出契约 `{"tool_uses":{"<id>":{"outcome":"not_flagged"|"flagged","reason":"..."}}}`，否则解析失败并按 `fail_closed` 处理。

### `[guards.<name>]`

见各 guard 模块文档：

- [guard-claude-safeguards.md](guard-claude-safeguards.md)
- [guard-dsh-review.md](guard-dsh-review.md)
- [guard-codex-review.md](guard-codex-review.md)

## 3. 配置校验

启动时拒绝：

- 未知字段；
- 重复 route 名；
- 未知 `upstream` / `guard` / `classifier` 引用；
- `action = "guard"` 但未指定 `guard`；
- `action = "passthrough"` 但指定了 `guard`；
- 循环引用（classifier upstream 指向本网关自身）；
- `policy` 与 `policy_file` 同时设置、`policy` 为空、`policy_file` 不可读或内容为空。

## 4. 环境变量

v1 只支持配置文件。敏感 header 由 agent 透传，不写入配置文件；如需静态认证，使用 `[upstreams.<name>.headers]` 或 `[classifiers.<name>.headers]`，并确保配置文件权限为 `0600`。
