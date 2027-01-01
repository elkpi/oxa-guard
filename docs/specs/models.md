# 模型目录（models）

## 1. v1：透传

- `GET /v1/models`、`GET /v1/models/{id}` 按 route 转发。
- 独立配置 `model_catalogs`：

```toml
[[routes]]
name = "models-default"
priority = 10
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "models-codex"
priority = 5
match = { path_prefix = "/codex/v1/models" }
action = "passthrough"
upstream = "codex-catalog"
rewrite_path = "/v1/models"
```

- `upstream` 的 base_url 可以与 chat upstream 不同（Codex 的 8317 catalog 单独配置）。
- 认证、query、header 原样转发；不解析模型列表，不做缓存（后续可加 TTL 缓存）。
- 客户端配置：
  - Claude Code：`ANTHROPIC_BASE_URL` 指向网关即可，模型列表走网关 `/v1/models`。
  - Codex：`model_catalog_url = "http://127.0.0.1:3426/codex/v1/models"`，由网关转发到实际 catalog。
  - dsh：provider `baseURL` 指向网关，模型发现走网关 `/v1/models`。

## 2. 后续：受控目录

预留 `model_catalog` 配置结构（v1 不实现）：

- 逻辑模型名 → 上游模型名；
- 按 agent/protocol 过滤可见模型；
- 提供 context window / max output / reasoning 档位元数据；
- 请求侧按逻辑名映射到上游模型；
- 目的：修复 Claude Code 对自定义模型按 1m context 处理的问题，并精确控制每个 agent 能看到/使用的模型。

## 3. 未决

- Claude Code 期望的 `/v1/models` schema（Anthropic 风格还是 OpenAI 风格）需要 M0 抓包确认。
- Codex 的 `model_catalog_url` 是独立服务（8317），当前从本机不可达；需要确认是否由网关代理或直接在 Codex 配置中指向网关。
- 是否需要在 v1.1 引入受控目录，取决于 context window 和模型可见性问题的实际影响。
