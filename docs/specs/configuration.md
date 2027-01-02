# 配置参考

## 1. 完整示例

```toml
# 可选：Codex 模型目录内存注入（默认开启），使 Codex reviewer 默认使用 codex-auto-review 并命中 codex-review 路由
# codex_catalog_inject = true
# codex_catalog_model = "codex-auto-review"
# 可选：分别覆盖内嵌官方（Codex 0.180.0）reviewer 的 policy_template / node_repl_policy，默认使用内嵌值，不写外部文件
# codex_catalog_policy_template = "..."
# codex_catalog_node_repl_policy = "..."
# 可选：reviewer 选择策略，"gateway"（默认，统一覆盖上游 override 由网关指定 reviewer）或 "upstream"（保留上游 override）
# codex_catalog_reviewer_policy = "gateway"

[server]
listen = "127.0.0.1:3426"
max_body_bytes = 33554432            # 32 MiB；超过的 guarded 请求返回 413
upstream_connect_timeout = "10s"
upstream_read_timeout = "10m"
stream_idle_timeout = "10m"
shutdown_grace = "10s"

[logging]
level = "info"
format = "text"                      # text | json；同时作用于 stdout 与文件
# file = "/var/log/oxa-guard/oxa-guard.log" # 可选；当前日志软链接（实际文件按周期命名）
rotation = "daily"                   # minutely | hourly | daily（本地时区，决定文件名时间粒度）
# max_file_size = "100M"             # 可选；单文件大小上限（K/M/G/T，1024 进制；也可写字节数）
max_log_files = 30                   # 最多保留的日志文件数（含当前文件）
log_request_bodies = false           # 默认 false；即使 true 也脱敏
log_response_bodies = false
# session_id_prefix = "node-a:"      # 可选；日志中 session_id 的前缀，默认不配置则与原始 session_id 一致

[metrics]
enabled = true
path = "/metrics"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true            # 可选，默认 false；下游 Responses WS 时优先原生上游 WS，不支持则内部降级 HTTP/SSE
# api_key = "sk-..."                 # 可选：配置后使用网关侧 AK 对接，不再透传客户端 AK；默认不配置则透传客户端认证头
# [upstreams.magpie.headers]         # 可选：附加/覆盖发往该 upstream 的请求头（如自定义鉴权头）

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

### 顶层模型目录注入配置

| 字段 | 默认 | 说明 |
|---|---|---|
| `codex_catalog_inject` | `true` | 对 Codex 模型目录请求（`GET`、路径为 `/models` 或以 `/models` 结尾（忽略末尾 `/`），且 `originator` 以 `codex` 开头，或 query 带 `client_version` 且 `User-Agent` 含 `codex`）在内存中处理 reviewer 模型。非 Codex 的 `/v1/models` 请求保持纯透传。设为 `false` 可整体关闭 |
| `codex_catalog_model` | `"codex-auto-review"` | 注入的 reviewer 模型 slug；注入条目使用 `visibility = "hide"`、`supported_in_api = true`、`default_reasoning_level = "low"` 与内嵌官方 `model_messages.auto_review` 策略消息等字段。不能为空字符串；上游目录已存在该 `slug` 时不重复注入。上游默认从 `/v1/codex/models` 拉取（若 route 设置了 `rewrite_path` 则使用 `rewrite_path`），原 query 与认证透传，不写本地文件。若配置了 `codex_review` 路由，`codex_catalog_model` 必须包含在其 `match.model` 中（或该路由 `match.model` 为空），否则启动拒绝 |
| `codex_catalog_policy_template` | 内嵌官方值 | 可选；覆盖注入条目 `model_messages.auto_review.policy_template`（用于 Codex 升级后官方策略模板变更时指定新版本），配置后不能为空/纯空白 |
| `codex_catalog_node_repl_policy` | 内嵌官方值 | 可选；覆盖注入条目 `model_messages.auto_review.node_repl_policy`，配置后不能为空/纯空白 |
| `codex_catalog_reviewer_policy` | `"gateway"` | `"gateway"`：网关把目录中其他条目的 `auto_review_model_override` 统一设为 `codex_catalog_model`，确保 Codex 选择网关 reviewer 并命中 `codex_review` 路由；`"upstream"`：保留上游 override 不改动 |

### `[server]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `listen` | `127.0.0.1:3426` | 监听地址；默认只监听 loopback |
| `max_body_bytes` | 32 MiB | guarded 请求 body 上限，超过返回 413；也是 WS 单条消息与 HTTP 降级响应/请求 body 上限，WS 超限 Close `1009` |
| `upstream_connect_timeout` | `10s` | 上游连接超时 |
| `upstream_read_timeout` | `10m` | 上游响应头/读超时 |
| `stream_idle_timeout` | `10m` | SSE 两个 chunk 或 WS 活动流数据消息之间的最大间隔 |
| `shutdown_grace` | `10s` | 退出时等待在途请求/已升级 WS 连接关闭的时间；超时后 abort 剩余连接任务 |

### `[logging]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `level` | `info` | `trace` / `debug` / `info` / `warn` / `error`；`RUST_LOG` 优先生效 |
| `format` | `text` | `text` / `json`；同时作用于 stdout 与文件 |
| `file` | 未设置 | 本地日志文件路径，作为指向当前实际日志文件的软链接；相对路径按配置文件所在目录解析；设置后 stdout 仍写入 |
| `rotation` | `daily` | 本地时区时间轮转：`minutely` / `hourly` / `daily`；跨周期后首次写入触发，例如 `hourly` 在本地整点后第一条日志切换；同时决定实际文件名的时间粒度 |
| `max_file_size` | 未设置 | 单文件大小上限，>0；支持 `K` / `M` / `G` / `T`（1024 进制，也可写 `KB` / `MiB` 等）或纯字节数，如 `"10M"`、`"1G"`、`"104857600"`；TOML 字符串需加引号；与 `rotation` 同时生效，任一条件满足即在下一条日志前轮转 |
| `max_log_files` | `30` | 最多保留的日志文件数上限（含当前文件，>0）；超出时删除最旧文件 |
| `log_request_bodies` | `false` | 默认关闭；即使开启也会脱敏 |
| `log_response_bodies` | `false` | 默认关闭；即使开启也会脱敏 |
| `session_id_prefix` | 未设置 | 可选字符串；仅给日志中的 `session_id` 字段加前缀（如 `"node-a:"` 时日志记为 `node-a:<session_id>`），默认不配置或为空字符串时与原始 `session_id` 完全一致；请求内所有日志（含 `request completed`、`warn`）均生效；无会话时的占位符 `-` 不加前缀；只影响日志展示，不影响上游透传或分类器的会话 header；不允许包含控制字符 |

设置 `file` 后，实际日志文件按 `rotation` 粒度以本地时间命名（`<basename>_<时间>.<ext>`）：`minutely` 为 `<YYYY-MM-DD-HH-MM>`，`hourly` 为 `<YYYY-MM-DD-HH>`，`daily` 为 `<YYYY-MM-DD>`（例如 `oxa-guard_2027-01-01-19.log`）。配置的 `file` 路径（例如 `oxa-guard.log`）是指向当前实际文件的软链接，轮转时自动更新；同一周期内因大小上限多次轮转时追加 `.restart-NNNN`（例如 `oxa-guard_2027-01-01-19.restart-0001.log`）。文件以追加方式打开，重启后继续写入当前周期文件。写入先缓冲、周期 flush，进程正常退出时立即 flush。文件大小判断在下一条日志写入前进行，因此单文件最多超出 `max_file_size` 一条日志。文件中的 `text` 输出不含 ANSI 颜色转义（stdout 保持终端着色）。

### `[upstreams.<name>]`

| 字段 | 默认 | 说明 |
|---|---|---|
| `base_url` | 必填 | 上游基础 URL（仅来自配置，不接受请求中的绝对 URL） |
| `api_key` | 未设置 | 可选；网关侧认证 AK。配置非空值后，所有经此 upstream 的代理请求先移除客户端的 `Authorization` / `x-api-key` / `api-key`，再写入本服务的 `Authorization: Bearer <api_key>` 和 `x-api-key: <api_key>`（兼容两类网关鉴权习惯）；未配置时不改变客户端认证头（原样透传）。分类器 `auth = "config"` 也使用此值 |
| `headers` | `{}` | 可选字符串表；附加/覆盖发往该 upstream 的请求头。若表内包含认证头（`Authorization` / `x-api-key` / `api-key`，大小写不敏感）或已配置 `api_key`，会先移除客户端的这三类认证头再写入（客户端 AK 不会与网关 AK 混用）；非认证自定义头仅覆盖同名头或追加，不影响客户端认证透传。表内同名 header 最后写入，可覆盖 `api_key` 生成的默认头（如只想发 `x-api-key`，可不配 `api_key` 而只在此写 `x-api-key`） |
| `supports_websockets` | `false` | 是否声明该 upstream 支持 Responses WebSocket。`true` 时下游 Responses WS 优先原生上游 WS，明确不支持状态（`426`/`404`/`405`/`501`）时网关内部降级 HttpSse；`false` 时直接 HttpSse（Codex 仍通过 WS 连接网关）。只影响下游 WS 路径，不影响普通 HTTP/SSE。详见 [websocket.md](websocket.md) |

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
- 重复 route 名；
- 未知 `upstream` / `guard` / `classifier` 引用；
- `action = "guard"` 但未指定 `guard`；
- `action = "passthrough"` 但指定了 `guard`；
- 循环引用（classifier upstream 指向本网关自身）；
- `policy` 与 `policy_file` 同时设置、`policy` 为空、`policy_file` 不可读或内容为空；
- `logging.rotation` 不在 `minutely` / `hourly` / `daily`；
- `logging.file` 为空字符串、`logging.max_file_size` 为 0 或格式非法、`logging.max_log_files = 0`；
- `logging.session_id_prefix` 包含换行符等控制字符；
- `upstreams.<name>.api_key` 为空字符串或不是合法 HTTP header 值；
- `upstreams.<name>.headers` 包含非法 header 名或非法 header 值；
- `codex_catalog_inject = true` 时 `codex_catalog_model` 为空字符串或纯空白，或配置了空白的 `codex_catalog_policy_template` / `codex_catalog_node_repl_policy`；
- `codex_catalog_reviewer_policy` 不是 `"gateway"` 或 `"upstream"`；
- `codex_catalog_inject = true` 且存在 `guard = "codex_review"` 路由，但所有 `codex_review` 路由的 `match.model` 都不包含 `codex_catalog_model`。

**未知字段处理**：所有配置表（含 `routes` / `routes.match` / `upstreams.*` / `classifiers.*` 等嵌套表）遇到不认识的字段不再拒绝启动，而是忽略该字段，并在日志初始化完成后逐条输出 `WARN` 日志（消息 `unknown config field ignored`，字段 `field` 为完整路径，如 `logging.unknown_log`、`routes[0].match.unknown_match`、`upstreams.magpie.foo`），便于排查配置拼写错误。已知字段的类型错误或非法取值仍按上表拒绝启动；若 `logging.level` 过滤级别高于 `warn`（如 `error`），按日志过滤规则不输出该 warning。

## 4. 环境变量

v1 只支持配置文件。默认情况下客户端认证 header（`Authorization`、`x-api-key` 等）由 agent 透传，不写入配置文件；如需网关侧静态认证，使用 `[upstreams.<name>]` 的 `api_key` 或 `[upstreams.<name>.headers]`（分类器在 `auth = "config"` 时使用其所引用 upstream 的 `api_key` / `headers`），配置文件含密钥时须确保权限为 `0600`；`api_key` 与 header 值不写入日志或校验报错。
