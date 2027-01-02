# 模型目录（models）

## 1. 普通模型列表透传

- 非 Codex 目录请求的 `GET /v1/models`、`GET /v1/models/{id}` 按 route 透传，不解析、不修改响应。
- 客户端（如 OpenAI SDK、Claude Code 辅助查询）不带 Codex 目录特征时，即使 `codex_catalog_inject = true` 也保持纯透传。

## 2. Codex 模型目录注入（默认开启）

### 2.1 配置

```toml
codex_catalog_inject = true            # 可选，默认 true
codex_catalog_model = "codex-auto-review"  # 可选，默认 "codex-auto-review"
```

- `codex_catalog_model` 配置后不能为空字符串（或纯空白），否则配置校验失败。
- 两项配置保存在网关内存与每次请求的处理过程中，**不写本地模型目录文件，也不需要独立模型目录服务**。

### 2.2 触发条件

同时满足以下条件时进入内存注入分支，否则走原有 route 透传：

1. 请求方法为 `GET`，`server` 路由表已匹配到 route（通常复用 `path_prefix = "/v1/models"` 的 passthrough 路由，无需额外配置）；
2. `codex_catalog_inject = true`；
3. 请求 path 为 `/v1/models` 或以 `/v1/models` 结尾（如 `/codex/v1/models`）；
4. 具备 Codex 目录请求特征（满足其一）：query 含 `client_version` 参数，或 `originator` header 以 `codex` 开头（大小写不敏感）。

### 2.3 上游请求与内存注入

- 上游目录地址：`upstream.base_url` 的 path 替换为 `route.rewrite_path`（若设置）或默认 **`/v1/codex/models`**；原 query（含 `client_version`）透传。上游 magpie 在携带 `client_version` 时返回完整 Codex 格式目录 `{"models": [...]}`。
- 复用 `Proxy` 的 HTTP client（连接池、超时、rustls）与认证/header 规则（`filter_request_headers` + `apply_upstream_auth`）；向上游发送时移除 `accept-encoding`，确保网关能直接解析未压缩 JSON。
- 上游返回非 2xx：原样透传状态码、过滤后的响应头与 body，不注入模型。
- 上游返回 2xx：
  - 有界读取 body（上限 `server.max_body_bytes`），解析为 JSON；
  - 若 `models` 数组中已存在 `slug == codex_catalog_model` 的条目，保留上游原条目、不重复注入；
  - 否则在 `models` 末尾注入一条模型描述（上游响应不是 JSON 对象时返回 `502`，不伪造目录）；
  - 序列化后返回 `200`，`Content-Type: application/json`；因 body 已被修改，移除上游 `etag`、`content-encoding`、`content-length`、`transfer-encoding` 等头。
- 注入条目默认字段（以 `codex-auto-review` 为例）：
  - `slug` / `display_name`：`codex_catalog_model` 配置值；
  - `visibility`：`"hide"`（仅用于 reviewer，不在用户模型选择列表展示）；
  - `supported_in_api`：`true`；
  - `default_reasoning_level`：`"low"`；
  - `supported_reasoning_levels`：包含 `low` 档位说明；
  - `shell_type`：优先取上游目录首个模型的 `shell_type`，缺失时为 `"shell_command"`；
  - `priority`：`43`；`support_verbosity`：`false`；`truncation_policy`：`{"mode": "tokens", "limit": 10000}`；`experimental_supported_tools`：`[]`；
  - `base_instructions` 与 `model_messages.instructions_template`：取上游目录首个非空指令模板（优先 `model_messages.instructions_template`，其次 `base_instructions`），均缺失时使用默认非空指令字符串。Codex `ModelsResponse` 的自定义反序列化要求每个模型必须带其中之一，缺失会导致整张目录解码失败。

### 2.4 与 Codex 客户端配合

- Codex 0.180.0 在 `base_url` 为明文 `http://` 且**未配置** `model_catalog_url` 时不会发起模型目录请求（`supports_gateway_catalog` 要求 https 或显式 `model_catalog_url`）。因此 Codex 侧需配置：
  `model_catalog_url = "http://<oxa-guard>/v1/models"`（或其他以 `/v1/models` 结尾的网关地址）。
- Codex 会请求 `GET {model_catalog_url}?client_version=<version>`，要求响应为 `{"models": [...]}`（不是 OpenAI `{"data": [...]}`）。网关注入 `codex-auto-review` 后，Codex 的 reviewer 请求 `model = codex-auto-review`，从而命中 `codex-review` 路由与 `codex_review` guard。
- 客户端 Codex 自身的目录缓存（内存与 `models_cache.json`）由 Codex 管理；oxa-guard 不缓存、不落盘模型目录。

## 3. 其他模型目录路由

- 若上游本身已是 Codex 原生目录格式且无需注入，可保持 `action = "passthrough"` 并配置 `codex_catalog_inject = false`，或使用普通 `rewrite_path` 转发。
