# 运行时

## 1. Rust 工程结构

```
oxa-guard/
├── Cargo.toml                     # workspace
├── rust-toolchain.toml            # 固定 stable
├── src/
│   ├── main.rs                    # 启动、信号、配置路径
│   ├── config.rs                  # TOML 结构 + 校验
│   ├── server.rs                  # axum 路由与 handler
│   ├── proxy.rs                   # 上游请求、header/query 透传
│   ├── route.rs                   # route 匹配 + WS 静态候选规划
│   ├── websocket.rs               # WS WsPeer/WsMessage、CreateProcessor、AxumPeer、响应 patch
│   ├── websocket_native.rs        # 原生上游 WS 握手与 NativeWs 状态机
│   ├── websocket_http.rs          # HttpSse 降级、warmup/full retry/中断与响应转换
│   ├── pipeline.rs                # 请求/响应生命周期编排
│   ├── wire.rs                    # serde_json Value patch 工具
│   ├── sse.rs                     # 异步 SSE frame 拆分 + oxa Frame 编码
│   ├── models.rs                  # Codex 模型目录注入（普通 /v1/models 透传在 proxy/server）
│   ├── metrics.rs                 # Prometheus 指标
│   └── guards/
│       ├── mod.rs                 # Guard trait / RoutePlan
│       ├── claude_safeguards.rs
│       ├── dsh_review.rs
│       └── codex_review.rs
├── tests/
│   ├── fixtures/                  # 脱敏请求/响应/SSE
│   ├── route_test.rs
│   ├── sse_test.rs
│   ├── guard_test.rs
│   └── e2e_mock.rs
├── docs/
│   ├── captures/                  # M0 抓包记录（脱敏）
│   └── specs/                     # 本文档集
└── scripts/
    ├── build-static.sh
    └── e2e/
```

## 2. 依赖

| 类别 | crate | 说明 |
|---|---|---|
| async runtime | `tokio` | rt-multi-thread / macros / signal / time |
| HTTP server | `axum` + `hyper` | wildcard path、Stream body |
| HTTP client | `reqwest`（`default-features = false`, `rustls-no-provider`, `stream`, `http2`） | 上游转发、SSE stream |
| WebSocket | `axum`（`ws` feature）+ `tokio-tungstenite = "=0.29.0"`（`rustls-tls-native-roots`，关闭默认 TLS） | 下游升级、原生上游 WS；不引入 native-tls/openssl |
| body | `http-body-util`, `bytes`, `futures-util`, `tokio-util` | 流式转发 |
| JSON | `serde`, `serde_json`（`arbitrary_precision`, `raw_value`） | 原始 JSON patch |
| TOML | `toml` | 配置 |
| 错误 | `thiserror`, `anyhow` | 内部错误 |
| 日志 | `tracing`, `tracing-subscriber`, `flexi_logger` | 结构化日志；stdout + 可选本地文件（本地时间/大小轮转、历史文件数限制） |
| 指标 | `prometheus-client` 或 `metrics` + exporter | /metrics |
| URL | `url` | 上游地址 |
| 协议 | `oxa-ir`, `oxa-anthropic`, `oxa-responses`, `oxa-chatcompletions`, `oxa-sse`, `oxa-modelmap` | crates.io 发布版本（当前锁定 `=4.4.1`）；升级时显式修改版本并更新 `Cargo.lock` |
| 测试 | `insta`, `tokio-test`, `axum` test helpers | 快照与集成测试 |

具体版本在实现时锁定，不直接使用 `*` 或不受控的 latest。

## 3. 构建约束

- `panic = "unwind"`，HTTP 请求处理入口（`proxy_handler`）与所有经 `ConnectionTracker` 跟踪的 WebSocket 连接任务外层统一包 `catch_unwind`；同时 `logging::init` 安装全局安全 panic hook（只输出固定的 `panic` 事件标识与源码 `location` 文件/行/列号，**绝不输出 panic payload 字符串**，避免默认 panic hook 在 `catch_unwind` 前把请求内容写到 stderr）。panic 时 HTTP 返回 500 并递增 `errors_total`，WS 连接任务记 `connections_total{outcome="error"}`、`errors_total{reason="protocol"}` 并释放 `active` 连接计数与 gauge（`ConnectionTracker` 在 `tokio::spawn` 前创建 RAII guard 并 move 进任务，`close_all` 使用 `send_replace(true)` 持久保存关闭状态供后订阅任务读取）；上游 `reqwest::Error` 返回上层记录前统一调用 `without_url()` 去除 URL 与 query；
- release：`lto = true`、`codegen-units = 1`、`strip = true`；
- 静态构建：`rustup target add <target>` + `musl-tools`（原生架构，`scripts/build-static.sh`），或 `cargo-zigbuild`（交叉）；`ring` 含 C/汇编代码，需要对应 target 的 C 编译器；
- TLS 只用 rustls，不引入 `native-tls` / `openssl`；
- musl 下 DNS：下游用 IP 时无问题；用主机名时考虑 `hickory-resolver`；
- CI（`.github/workflows/ci.yml`）：
  - `test`：原生矩阵 `ubuntu-latest`（amd64）与 `ubuntu-24.04-arm`（arm64），运行 `cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked --all-targets`、`cargo build --locked --release`；
  - `diff-coverage`：`ubuntu-latest` 上基于官方 `llvm-tools-preview`（`scripts/diff-coverage.sh`）检查增量（diff）行覆盖率，默认门槛 80%，并在 PR 评论区原地更新报告评论、通过 `diff-coverage-report` commit status 在 PR 底部 checks 列表直接显示覆盖率摘要（详见 [testing.md](testing.md) 第 7 节）；
  - `static-build`：在对应架构的原生 runner 上分别构建 `x86_64-unknown-linux-musl`（amd64）与 `aarch64-unknown-linux-musl`（arm64），安装 `musl-tools` / `musl-dev`，通过 `CC_<target>` 与 `CARGO_TARGET_<TARGET>_LINKER` 指向 `musl-gcc`，校验产物为静态链接（`statically linked` 或 `static-pie linked`）。
- 发布（`.github/workflows/release.yml`）：在 `release: published` 或手动 `workflow_dispatch`（指定 tag）时，用同一原生矩阵构建静态二进制，命名 `oxa-guard-<tag>-<target>` 并附带 `.sha256`，上传到对应 GitHub Release。

## 4. 错误处理

- 对 Anthropic Messages face：返回 Anthropic 风格 `{"type":"error","error":{"type":"...","message":"..."}}`。
- 对 OpenAI face：返回 `{"error":{"message":"...","type":"...","code":...}}`。
- 上游 4xx/5xx：原样透传状态码、header、body。
- 网关自身错误：`400`（请求结构错误）、`413`（body 超限）、`502`（上游连接/转换失败）、`504`（网关内部超时，仅在非 guard 场景）。
- WebSocket：握手规划失败/候选不唯一返回 `426`；消息级错误返回带 status 的 Responses wrapped error；Close code 使用 `1003`（Binary）、`1008`（并发 create）、`1009`（消息超限）、`1001`（shutdown/timeout）；升级后不自动重放/不切换 transport。详见 [websocket.md](websocket.md)。

## 5. Header 透传

- 透传：`Authorization`、`x-api-key`、`anthropic-beta`、`OpenAI-*`、`x-deepseek-harness-*`、`user-agent`、自定义 header、query。
- 上游认证覆盖：默认客户端认证头原样透传；当目标 upstream 配置了 `api_key`（非空）或 `headers` 中含认证头时，先移除客户端的 `Authorization` / `x-api-key` / `api-key` 再写入网关侧值（`api_key` 展开为 `Authorization: Bearer <api_key>` 与 `x-api-key: <api_key>`，最后应用 `upstream.headers` 覆盖），未配置认证覆盖时即使存在非认证 `upstream.headers` 也不改动客户端认证头。
- 不转发 hop-by-hop：`Connection`、`Keep-Alive`、`Proxy-Authenticate`、`Proxy-Authorization`、`TE`、`Trailer`、`Transfer-Encoding`、`Upgrade`。
- 重新计算 `Content-Length`；不转发原 `Host`。
- guarded 路径：移除 `Accept-Encoding`，确保能解析 JSON/SSE；非 guarded 路径保留。
- `anthropic-beta` 的 `dangerous-tool-use-2026-09-03` 在 `strip_beta_header = true` 时移除，其他 beta 保留。

## 6. 安全与隐私

- 不打印、不记录任何 API key、Bearer token、`ANTHROPIC_AUTH_TOKEN`、`Authorization`、`x-api-key`；配置中的 `upstreams.*.api_key` 与 `upstreams.*.headers` 的值同样不写入日志或配置校验错误（日志中 header 值统一 `[redacted]`）。
- 分类器会看到 transcript、工具输入/输出；README 明确写出数据流与隐私边界。
- `safeguards.classifier_context` 可能包含 cwd、home、trusted directories、git state；默认只发给配置的分类器 upstream，不写入日志。
- 默认只监听 `127.0.0.1`；非 loopback 需要显式配置并建议前置 TLS。
- 上游 URL 只来自配置，不接受请求中的绝对 URL，避免 SSRF。
- 分类器请求不进入 route，防止递归和越权路由。

## 7. 可观测性

- `GET /healthz`：进程存活。
- `GET /readyz`：配置已加载、upstream 可解析（不做主动探测）。
- `GET /metrics`：Prometheus 文本。
- 指标：
  - `oxa_guard_requests_total{route,source_face,target_face,guard,status}`；
  - `oxa_guard_request_duration_seconds`（histogram）；
  - `oxa_guard_classifier_total{result,reason}`；
  - `oxa_guard_classifier_duration_seconds`；
  - `oxa_guard_stream_errors_total{route}`；
  - `oxa_guard_conversion_loss_total{route,reason}`；
  - WebSocket 指标：`oxa_guard_websocket_connections_total{transport,outcome}`、`oxa_guard_websocket_active_connections{transport}`、`oxa_guard_websocket_fallback_total{reason}`、`oxa_guard_websocket_full_retry_total`、`oxa_guard_websocket_warmup_emulated_total`、`oxa_guard_websocket_interrupt_transport_cancelled_total`、`oxa_guard_websocket_errors_total{reason}`、`oxa_guard_websocket_request_duration_seconds{transport,route,guard}`。
- 日志字段：`session_id`、`client_ip`、`request_id`、route、method、path、source/target face、model（可脱敏）、status、duration、guard、classifier_result；不记录 body。WebSocket 另见 `websocket_connection` 连接 span（connection_id/session_id/client_ip/path/upstream/transport）与 `websocket_request` 逻辑请求 span（transport/route/guard/耗时）；不记录 payload、response id、previous_response_id、query、认证或 model。
- 请求日志：命中路由后创建 `request` span（字段 `session_id`、`client_ip`、route、method、path），span 内所有日志（含流式响应后台任务）自动携带这些字段；请求结束输出 `request completed`（`status`、`duration_ms`）。`session_id` 提取顺序与 [guard-claude-safeguards.md](guard-claude-safeguards.md) 的会话关联一致：`X-Magpie-Session` 优先，其次各 agent 会话 header，最后请求 body 的 `metadata.user_id`；缺失时为 `-`。日志中的 `session_id` 可叠加可选配置 `logging.session_id_prefix`（非空时拼在提取到的 `session_id` 前面，默认未配置或为空字符串则保持原值；无会话占位符 `-` 不加前缀），仅影响日志字段，不改变透传或分类器的会话 header。`client_ip` 只记录 IP（不含端口），取值顺序：`X-Forwarded-For` 首个值（按逗号切分后 trim，须解析为合法 IPv4/IPv6）→ `X-Real-IP`（trim 后须为合法 IP）→ TCP 连接对端 IP（通过 `into_make_service_with_connect_info::<SocketAddr>()` 注入）→ `-`；非法代理头忽略，避免日志注入；IPv4-mapped IPv6 形式（如双栈监听到的 `::ffff:127.0.0.1`）统一归一化为 IPv4 格式输出。
- 日志输出：始终写 stdout；配置 `logging.file` 时按同一 `format` 同时写入本地文件。文件按本地时区轮转（`minutely` / `hourly` / `daily`），实际文件按周期命名（如 `<basename>_<YYYY-MM-DD-HH>.<ext>`），配置的 `file` 路径为指向当前文件的软链接；可叠加单文件大小上限与文件数上限；退出时 flush。详见 [configuration.md](configuration.md)。

## 8. 版本与发布

- 版本号遵循 SemVer 2.0.0；未正式发布前使用 `0.x.y-rc.N`。
- 首个正式版本：`0.1.0`（RC 渠道：`0.1.0-rc.1`）。
- RC 渠道完成构建、集成、真实 agent 验证后，才提升为 `0.1.0`；提升时不再改代码。
- 二进制、容器镜像、Git tag 使用同一版本号：`v0.1.0-rc.1` / `v0.1.0`。
