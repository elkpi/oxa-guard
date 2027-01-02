# 测试与 M0 抓包

## 1. 单元测试

- route 匹配：path/model/system_prefix/header、priority、首个命中。
- `wire.rs`：JSON patch 保留未知字段与数字原文（`arbitrary_precision`）。
- `sse.rs`：多行 data、注释、CRLF、半包/粘包、最后一个 `message_delta` 扣帧。
- Claude verdict 映射：evaluated/flagged/unavailable、缺失 id、非法 JSON。
- dsh / Codex 改写：三种 face 的 model/reasoning 字段位置。
- 配置校验：未知字段忽略并记录 `ignored_fields` / 输出 `WARN` 日志（已知字段类型错误仍拒绝）、重复 route、未知引用、`policy` / `policy_file` 互斥与文件读取；`logging` 轮转字段、相对路径解析与零值校验。

## 2. 夹具与快照

- `tests/fixtures/claude_safeguards/`：脱敏的请求、非流式响应、流式 SSE。
- `tests/fixtures/dsh_review/`：chat / responses / messages 三种 review 请求。
- `tests/fixtures/codex_review/`：Responses review 请求与响应。
- WebSocket 与模型目录测试使用测试内联构造的脱敏样例，公共 mock、`ScriptedPeer`、握手服务器与 `recv_timeout`/`text_json`/`close_code` 辅助函数统一放在 `tests/common/mod.rs`。
- 用 `insta` 快照断言 output frame 序列。

## 3. 集成测试

- `tests/e2e_mock.rs`：本地启动 mock upstream（axum），模拟：
  - 正常流式 / 非流式；
  - 分类器超时、返回非法 JSON、返回部分 tool_use；
  - SSE 中断、上游 5xx。
- 断言：header/query 透传、未知 body 字段保留、SSE 顺序、注入位置、fail-closed。
- `tests/logging_*_test.rs`：文件日志按大小轮转、按周期命名并以软链指向当前文件、文件数清理、JSON 行、退出时 flush。
- `tests/session_log_test.rs`：请求日志携带 `session_id`（header 优先、`metadata.user_id` 兜底）、`request completed` 与请求内 warning 继承 span。
- `tests/session_prefix_log_test.rs`：配置 `logging.session_id_prefix` 后日志 `session_id` 加前缀（缺省 `-` 不加前缀、warning 继承前缀），上游收到的会话 header 保持原值；`tests/config_test.rs` 覆盖默认值、解析与控制字符拒绝。
- `tests/client_ip_log_test.rs`：请求日志携带 `client_ip`（`X-Forwarded-For` 首值 / `X-Real-IP` / 对端 socket IP / `-` 回退，非法代理头忽略，请求内 warning 继承 span）。
- `tests/upstream_auth_test.rs`：upstream 配置 `api_key` 或认证 `headers` 时替换客户端认证头且不透传客户端 AK，未配置时透传，非认证自定义头不影响客户端认证；配置校验错误与日志均不泄露密钥值。
- `tests/websocket_*_test.rs`：WS 静态规划、消息解析/guard/响应 model patch、原生握手与 NativeWs 状态机、HttpSse warmup/full retry/中断/SSE/JSON/error 转换、真实 socket 集成（101 metadata、426 降级、分片 1009、背压、shutdown、普通 HTTP 回归）与观测/隐私；使用 `ScriptedPeer` 做确定性背压与状态机测试。
- `tests/codex_catalog_test.rs`：Codex 模型目录注入与策略（默认开启、`gateway` 策略统一覆盖上游 `auto_review_model_override`、`upstream` 策略保留上游 override、自定义 slug 与路由匹配校验、官方 `auto_review` 策略内嵌与自定义覆盖、幂等不重复、非 Codex UA/普通请求纯透传、关闭开关、上游非 2xx 透传、合法 JSON 缺 `models` 或类型错误 502、上游错误日志不含 query、旧客户端 `<0.166` 1 MiB 裁剪保护、自定义 `rewrite_path`、路径尾斜杠与 `/models` 识别、注入指标）。

## 4. 真实 agent 验证

- Claude Code（2.1.346 或当前版本）：sandbox HOME/XDG，`ANTHROPIC_BASE_URL` 指向网关；验证 notice 消失、危险工具被 flag、正常工具放行、分类器超时被拒。
- Codex（0.177.3）：sandbox HOME，`model_provider` 指向网关；验证 reviewer 请求 model/effort 被改写、Codex 接受响应。
- Codex WebSocket（0.180.0 或更新版本）：分别在原生 WS 上游和 HTTP-only 上游上验证主对话、工具调用、auto review、预热、续接、中断、426 回退与关闭；验证增量 `previous_response_id` 不进入 HTTP 上游、全量重试只发一次 POST、响应 model 还原与无重复工具副作用。
- dsh：安装官方 auto-review，headless `--permission-mode auto --approval-policy never`；验证 review 请求 model 被改写、decision 正常解析。

## 5. 兼容性回归

- oxa 的 golden vectors 作为 dev-dependency 或子模块；每次升级 oxa 跑 `cargo test`。
- 用同一组夹具对三个 face 做 round-trip 转换，检查 loss 列表与关键字段。

## 6. M0 抓包清单（实现前必须完成）

M0 的目标是**确认协议细节**，不是写大量代码。

| 抓包 | 方法 | 需要确认 |
|---|---|---|
| Claude Code safeguards 请求 | `ANTHROPIC_BASE_URL` 指向本地 capture server，触发一次危险工具调用 | `safeguards` 完整结构、`classifier_context` 字段、beta header、请求是否流式 |
| Claude Code 主响应 | 同上，记录非流式 + 流式 | `message_delta` 与 `message_stop` 顺序、`safeguard_results` 注入后 Claude Code 是否接受 |
| Codex reviewer 请求 | `model_provider.base_url` 指向 capture server，触发 approval review | `model` 是否确为 `codex-auto-review`、`reasoning.effort`、`input` 结构、是否有其他可识别 header |
| Codex reviewer 响应 | mock upstream 返回不同 `model` 值 | Codex 是否校验响应 model；决定 `restore_response_model` 默认值 |
| Codex Responses WebSocket（C01–C08） | sandbox Codex + 本地脚本化 WS/HTTP 探针，按 `docs/captures/codex-websocket.md` 执行 | 握手头/101 metadata、主请求、reviewer、预热/续接、中断、原生上游、HttpSse 全链路、426/Close/错误、并发与 >1 MiB 分片；结果与脱敏记录保存在 capture 文档 |
| dsh auto-review（chat） | dsh provider baseURL 指向 capture server，启用官方 auto-review | `REVIEW_POLICY` 实际字节、system 位置、消息结构、是否流式 |
| dsh auto-review（responses / messages） | 同上切换 provider 协议 | 三种 wire 的 system 字段位置、reasoning 字段 |
| models 目录 | 分别请求 magpie `/v1/models` 与 Codex catalog `/v1/models` | 响应 schema、认证要求、UA 差异、context window 字段 |
| Claude Code models 请求 | capture server 记录 `/v1/models` | Claude Code 是否调用、期望的响应 schema、是否需要 context window |

抓包记录放在 `docs/captures/`，必须脱敏：不保留 Authorization、Cookie、完整 cwd/home、token、密钥、用户路径。抓包只用于设计确认，不进入生产配置。

**M0 通过条件**：经典 8 项至少完成 6 项，且 Claude / Codex / dsh 的识别字段有实测依据；Codex Responses WebSocket 的 C01–C08 必须全部 `verified`（见 `docs/captures/codex-websocket.md`）才进入 WS 实现。

## 7. 覆盖率与增量（diff）覆盖率

- 工具链：只使用 Rust 官方组件（`rustc -C instrument-coverage` + rustup `llvm-tools-preview` 中的 `llvm-profdata` / `llvm-cov`）与 Python 3 标准库，不依赖 `cargo-llvm-cov` / `tarpaulin` 等第三方工具。首次需执行 `rustup component add llvm-tools-preview`（默认源较慢时可设 `RUSTUP_DIST_SERVER=https://mirrors.ustc.edu.cn/rust-static` 镜像加速）。
- 本地脚本：`scripts/diff-coverage.sh`（内部调用 `scripts/diff_coverage.py`），统计口径为 **`src/**/*.rs` 在 `git diff -U0` 新增/修改行与 LCOV 插桩行（`DA`）的交集**中，被执行次数 > 0 的行占比（`tests/`、注释、空行等不计入分母；无变更可执行行时视为通过）。测试本身失败时不计算覆盖率，直接失败退出。
- 常用命令：
  - 未提交改动增量覆盖率（默认 `BASE_REF=HEAD`、门槛 80%）：`./scripts/diff-coverage.sh`
  - 分支相对 `origin/main` 的增量覆盖率（内部取 `git merge-base`，包含基准之后的已提交与未提交改动）：`./scripts/diff-coverage.sh origin/main`
  - 自定义门槛：`COVERAGE_MIN=90 ./scripts/diff-coverage.sh origin/main`（`COVERAGE_MIN=0` 只报告不拦截）
  - 跨轮累积（增量合并）覆盖率：`COVERAGE_NO_CLEAN=1 ./scripts/diff-coverage.sh`（默认每轮清空旧 `.profraw` 重算）
  - 不改动代码、只调门槛或基准重算（不重跑测试）：`python3 scripts/diff_coverage.py --lcov target/coverage/coverage.lcov origin/main --min 85`
- 编译与磁盘配置：
  - 默认 `CARGO_INCREMENTAL=0`、`CARGO_PROFILE_DEV_DEBUG=0`（LLVM covmap 自带行号映射，关闭 DWARF debuginfo 可显著减小插桩二进制体积；可用同名环境变量覆盖）；
  - `COVERAGE_TARGET_DIR` 指定插桩构建与 `.profraw` 目录（默认 `<repo>/target/coverage`，默认路径便于 CI 缓存）；若本机 `/data` 磁盘紧张，可设为 `/tmp/oxa-guard-cov` 使用 tmpfs（耗内存，用完需自行清理目录）。LCOV 报告固定写到 `<repo>/target/coverage/coverage.lcov`。
- 产物位置：`<repo>/target/coverage/`（已在 `.gitignore` 的 `/target` 内），不影响日常 `cargo test` 编译缓存。
- CI：`.github/workflows/ci.yml` 的 `diff-coverage` job 在 `ubuntu-latest` 上运行同一脚本：`pull_request` 基准为 `origin/${{ github.base_ref }}`，push 到 `main` 基准为 `github.event.before`（checkout 使用 `fetch-depth: 0`），默认门槛 `COVERAGE_MIN=80`；测试失败或增量覆盖率低于门槛时失败。
- PR 页面展示：脚本每次生成 `target/coverage/report.json` 与 `report.md`（并追加到 `$GITHUB_STEP_SUMMARY`），随后 `Publish coverage report to PR` 步骤（`if: always()`，调 `scripts/diff_coverage.py --publish`）完成：
  - 在 PR Conversation 评论区发布/原地更新一条固定报告（隐藏标记 `<!-- oxa-guard-diff-coverage -->` 识别，Markdown 表格列出合计覆盖率、门槛、分文件覆盖率与未覆盖行号），门槛未达标也会先发布评论再让 job 失败；
  - 通过 Commit Status API 上报 context 为 `diff-coverage-report` 的状态，`description` 直接显示在 PR 底部 checks 列表（如 `增量覆盖率 91.16%（165/181），门槛 80.00%`），状态为 `success` / `failure`（按门槛结果），点击跳转本次运行 Summary 页表格；
  - job 最小权限：`contents: read`、`pull-requests: write`、`statuses: write`；上报仅通过标准库 `urllib` 调 GitHub REST API；无报告（测试/构建提前失败）或无权限（如 fork 只读 token）时跳过/告警且不改变真实测试与门槛判定。
