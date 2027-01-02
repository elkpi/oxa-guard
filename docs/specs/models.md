# 模型目录（models）

## 1. 普通模型列表透传

- 非 Codex 目录请求的 `GET /v1/models`、`GET /v1/models/{id}` 按 route 透传，不解析、不修改响应。
- 客户端（如 OpenAI SDK、Claude Code 辅助查询）不带 Codex 目录特征时，即使 `codex_catalog_inject = true` 也保持纯透传。

## 2. Codex 模型目录注入（默认开启）

### 2.1 配置

```toml
codex_catalog_inject = true            # 可选，默认 true
codex_catalog_model = "codex-auto-review"  # 可选，默认 "codex-auto-review"
# codex_catalog_policy_template = "..."    # 可选，覆盖内嵌官方 reviewer policy_template
# codex_catalog_node_repl_policy = "..."   # 可选，覆盖内嵌官方 reviewer node_repl_policy
codex_catalog_reviewer_policy = "gateway"  # 可选，"gateway"（默认）或 "upstream"
```

- `codex_catalog_model` 不能为空字符串（或纯空白）；`codex_catalog_policy_template` 与 `codex_catalog_node_repl_policy` 若配置也不能为空白（仅在 `codex_catalog_inject = true` 时强制校验）。
- `codex_catalog_reviewer_policy` 只允许 `"gateway"` 或 `"upstream"`，其他值配置校验失败（无论 `codex_catalog_inject` 是否开启）。
- 路由匹配启动校验：当 `codex_catalog_inject = true` 且 `routes` 中存在 `guard = "codex_review"` 的路由时，至少一条 `codex_review` 路由的 `match.model` 必须包含 `codex_catalog_model`，否则启动拒绝并提示把该模型加入 reviewer 路由（防止自定义模型名后 reviewer 请求不命中 guard）。完全没有 `codex_review` 路由时允许启动（仅注入目录）。
- 两项配置保存在网关内存与每次请求的处理过程中，**不写本地模型目录文件，也不需要独立模型目录服务**。

### 2.2 触发条件

同时满足以下条件时进入内存注入分支，否则走原有 route 透传：

1. 请求方法为 `GET`，`server` 路由表已匹配到 route（通常复用 `path_prefix = "/v1/models"` 的 passthrough 路由，无需额外配置）；
2. `codex_catalog_inject = true`；
3. 请求 path 去掉末尾 `/` 后为 `/models` 或以 `/models` 结尾（如 `/models`、`/v1/models`、`/codex/v1/models`；不要求一定叫 `/v1/models`）；
4. 具备 Codex 目录请求特征（满足其一）：`originator` header 以 `codex` 开头（忽略大小写与首尾空白），或 query 含 `client_version` 参数且 `User-Agent` header 包含 `codex`（忽略大小写）。仅带 `client_version` 但 UA 与 `originator` 都不是 Codex 的请求视为普通客户端，保持纯透传。

### 2.3 上游请求与内存注入

- 上游目录地址：`upstream.base_url` 的 path 替换为 `route.rewrite_path`（若设置）或默认 **`/v1/codex/models`**。query 规则与普通 `Proxy` 转发一致：客户端请求带非空 query 时使用客户端 query（含 `client_version`），客户端未带 query 时保留 `upstream.base_url` 自带的 query。上游 magpie 在携带 `client_version` 时返回完整 Codex 格式目录 `{"models": [...]}`。
- 复用 `Proxy` 的 HTTP client（连接池、超时、rustls）与认证/header 规则（`filter_request_headers` + `apply_upstream_auth`）；向上游发送时移除 `accept-encoding`，确保网关能直接解析未压缩 JSON。
- 上游返回非 2xx：原样透传状态码、过滤后的响应头与 body，不注入模型。
- 上游返回 2xx：
  - 有界读取 body（上限 `server.max_body_bytes`），解析为 JSON；
  - 上游响应必须是 JSON 对象且包含数组类型的 `models` 字段；若不是对象、缺少 `models` 或 `models` 不是数组，返回 `502`（带固定脱敏错误消息），**绝不返回只剩注入条目的伪目录**；
  - 按 `codex_catalog_reviewer_policy` 处理条目：
    - **`"gateway"`（默认）**：由网关统一指定 reviewer——若目录中尚无 `slug == codex_catalog_model` 的条目则在末尾追加注入条目（`added = true`），已有则保留上游该条目（`added = false`）；随后把目录中**所有其他条目**的 `auto_review_model_override` 统一设为 `codex_catalog_model`。这样即使上游配置了 magpie `codexAutoReview` 等 override，Codex 也必定选择网关指定的 reviewer，并命中 `codex_review` 路由。
    - **`"upstream"`**：不改动上游条目的 `auto_review_model_override`，仅在目录缺少 `codex_catalog_model` 时追加注入条目（`added` 仅在本分支真正新增时为 `true`）；此时 reviewer 由上游 override / Codex 自身优先级决定。
  - 旧客户端 1 MiB 保护：当 query 中 `client_version` 解析出的版本 `< 0.166` 时，序列化后完整 JSON 不得超过 1 MiB 安全上限（`1_048_576` 字节）；超限时从上游 `models` 尾部开始裁除非 reviewer 条目（始终保留 `codex_catalog_model` 条目），裁剪条数写入响应头 `x-magpie-left-out` 并记录一条 `info` 日志。`client_version >= 0.166` 或无版本限制场景不裁剪；
  - 序列化后返回 `200`，`Content-Type: application/json`；因 body 已被修改，移除上游 `etag`、`content-encoding`、`content-length`、`transfer-encoding` 等头。
- 注入条目默认字段（以 `codex-auto-review` 为例）：
  - `slug` / `display_name`：`codex_catalog_model` 配置值；
  - `visibility`：`"hide"`（仅用于 reviewer，不在用户模型选择列表展示）；
  - `supported_in_api`：`true`；
  - `default_reasoning_level`：`"low"`；
  - `supported_reasoning_levels`：包含 `low` 档位说明；
  - `shell_type`：优先取上游目录首个模型的 `shell_type`，缺失时为 `"shell_command"`；
  - `priority`：`43`；`support_verbosity`：`false`；`truncation_policy`：`{"mode": "tokens", "limit": 10000}`；`experimental_supported_tools`：`[]`；
  - `base_instructions` 与 `model_messages.instructions_template`：取上游目录首个非空指令模板（优先 `model_messages.instructions_template`，其次 `base_instructions`），均缺失时使用默认非空指令字符串。Codex `ModelsResponse` 的自定义反序列化要求每个模型必须带其中之一，缺失会导致整张目录解码失败；
  - `model_messages.auto_review`：默认使用**内嵌的官方 `codex-auto-review` 策略消息**（取自 Codex `rust-v0.180.0` 官方 `models.json` 中 `codex-auto-review` 条目的 `model_messages.auto_review` 非空字段：`policy_template`、`policy`、`node_repl_policy`，编译进二进制，不读外部文件）。Codex 若缺 `auto_review` 会回退到内置策略模板，两者在“被拒后再次批准”和 `node_repl` 规则上存在差异，因此必须显式携带；
  - 可通过 `codex_catalog_policy_template` / `codex_catalog_node_repl_policy` 分别覆盖 `policy_template` / `node_repl_policy`（用于 Codex 升级后官方模板变更时由用户指定新模板）；`rejection_instructions`、`timeout_instructions` 官方为 null，不注入，由 Codex 使用内置回退。

### 2.4 与 Codex 客户端配合

- Codex 0.180.0 在 `base_url` 为明文 `http://` 且**未配置** `model_catalog_url` 时不会发起模型目录请求（`supports_gateway_catalog` 要求 https 或显式 `model_catalog_url`）。因此 Codex 侧需配置：
  `model_catalog_url = "http://<oxa-guard>/v1/models"`（或其他 `/models` 结尾的网关地址）。
- Codex 会请求 `GET {model_catalog_url}?client_version=<version>`，要求响应为 `{"models": [...]}`（不是 OpenAI `{"data": [...]}`）。网关注入 `codex-auto-review` 后，Codex 的 reviewer 请求 `model = codex-auto-review`，从而命中 `codex-review` 路由与 `codex_review` guard。
- 客户端 Codex 自身的目录缓存（内存与 `models_cache.json`）由 Codex 管理；oxa-guard 不缓存、不落盘模型目录。

## 3. 上游路径、兼容性与观测

- **上游目录拉取路径**：默认拉取上游 `/v1/codex/models`（Codex 原生 `{"models": [...]}` 格式）。若该 route 设置了 `rewrite_path`，则使用 `rewrite_path` 作为上游拉取路径（`rewrite_path` 在注入分支里指向“上游目录端点”）。
- **非 magpie 上游迁移注意**：旧版本对 `/v1/models` 是纯透传；`codex_catalog_inject` 默认开启后，Codex 目录请求会改向上游 `/v1/codex/models`（或 route `rewrite_path`）拉取。如果上游不支持 `/v1/codex/models` 且没有 `rewrite_path`，该路由对 Codex 目录请求会返回上游 404/错误状态（原样透传，不伪造）；此时可将 route `rewrite_path` 配成上游实际的 Codex 目录端点，或设 `codex_catalog_inject = false` 恢复纯透传。
- **观测**：实际新增注入条目（`added = true`）时，复用 `request` span 输出一条 `info` 日志（含注入的 slug 与目录模型数，不记录请求/响应体）并递增指标 `oxa_guard_codex_catalog_injections_total`；未新增条目时记 `debug` 日志且不递增该计数器（`gateway` 策略下若仅补充了 `auto_review_model_override` 而未新增条目，同样记 `debug` 日志）。
- **错误脱敏**：上游连接/超时等失败写 `warn` 日志时只记录脱敏后的错误描述（reqwest 错误统一经 `without_url()` 去除 URL 与 query），不打印原始 URL、query 或请求参数。
