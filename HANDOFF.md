# oxa-guard 交接文档

> 注：本文件是历史交接记录；当前规范以 [docs/specs/README.md](docs/specs/README.md) 为准。
>
> 来源：`/home/ping/work/magpie-claude-automode` 的 Claude 会话（2026-12-12 ~ 2026-12-13）。
> 目的：把之前关于 Claude Code auto mode、Codex auto-review、oxa 的调研结论和设计判断带到本项目，避免重复调研。
> 状态：**方案评估阶段，尚未写代码**。本仓库目前只有 `.git`，没有提交。

---

## 1. 项目目标

`oxa-guard`：一个**透明的 auto-review 网关**，放在 Claude Code / Codex 与下游 magpie（或任意 LLM gateway）之间。

它只做两件事：

1. **Claude Code**：识别 `/v1/messages` 请求里的 `safeguards`，在主响应里补齐 `safeguard_results`，让 Claude Code 的 server-side auto mode 认为 session eligible。
2. **Codex**：识别 auto-review（Guardian）的 reviewer 请求，按配置改写 `model` / `reasoning.effort`，其余透传。

其余全部透传给下游：

- `Authorization` / `x-api-key` / `anthropic-beta` / `OpenAI-*` 等 header；
- query、body、SSE 事件；
- 认证、模型路由、fallback、账号池，全部由下游负责。

**不做**：provider 路由、负载均衡、密钥管理、完整的协议转换（除非后续需要直连异构 provider）。

---

## 2. 用户约束与背景

- Claude Code 当前配置：
  - `ANTHROPIC_BASE_URL=http://192.168.6.16:3425`（magpie）
  - `CLAUDE_CODE_AUTO_MODE_SERVER=1`
  - `CLAUDE_CODE_AUTO_MODE_MODEL=claude-auto-mode`
  - 各档位 `ANTHROPIC_DEFAULT_*` 指向 `gpt-sol` / `gpt-terra` / `gpt-luna` 等路由组。
- 用户**不希望逐档位配置**模型；希望一个开关/透明网关覆盖所有模型。
- 分类器要能配置成 magpie 的模型或 `group/<id>` 路由组。
- 要消除“this session isn't eligible because your requests go through …”这条 notice，且**不走旧版本地分类器**。
- 同时考虑 Codex 的 auto-review。
- 可能用 Rust 实现；要求能编译成类似 Go 的纯静态单文件。
- 上游链路尚未最终确认：用户粘贴的 notice 里点名 `ocic-sip-boe.byted.org`，但用户明确说“我们这个项目不是 ocic 的”。**ocic 只是 notice 点名的网关，不是已确认的项目上游**；实际链路待确认。

---

## 3. 已确认的技术事实

### 3.1 Claude Code 新版 server-side review

- 请求：`POST /v1/messages`，body 顶层带 `safeguards`，header 带 `anthropic-beta: dangerous-tool-use-2026-09-03`。
- 请求示例（简化）：

```json
{
  "model": "claude-...",
  "messages": [...],
  "tools": [...],
  "safeguards": [{
    "type": "dangerous_tool_use",
    "classifier_context": {
      "v": 1,
      "permission_mode": "auto",
      "platform": "linux",
      "live_cwd": "...",
      "home_dir": "...",
      "rule_roots": {...},
      "auto_mode": {...},
      "trusted_directories": {...},
      "git_state": {...}
    }
  }]
}
```

- 响应：
  - 非流式：顶层 `safeguard_results`；
  - 流式：最后一个 `message_delta` 的 `delta.safeguard_results`。
- verdict 形态：

```json
{
  "safeguard_results": [{
    "type": "dangerous_tool_use",
    "status": {
      "type": "available",
      "tool_uses": {
        "toolu_01...": { "type": "evaluated", "outcome": "not_flagged" },
        "toolu_02...": { "type": "evaluated", "outcome": "flagged" }
      }
    }
  }]
}
```

- 失败：per-tool `{ "type": "unavailable", "reason": "timeout" | "truncated" | "error" | ... }`；Claude Code 会拒绝该动作（fail-closed）。
- `CLAUDE_CODE_AUTO_MODE_MODEL` **只影响旧版本地分类器**，不会把主请求改到别的模型；不要把方案建立在这个变量上。
- `CLAUDE_CODE_AUTO_MODE_SERVER=0` 关闭服务端 review；`1` 请求服务端 review。
- 旧版本地分类器预计 2027-01/02 结束（不同来源日期略有差异：Jan 15 / Feb 16, 2027）。

参考：
- https://code.claude.com/docs/en/auto-mode-classifier-billing
- https://code.claude.com/docs/en/llm-gateway-protocol
- https://code.claude.com/docs/en/permission-modes#server-side-classifier-review
- LiteLLM 参考实现：https://litellm.vercel.app/docs/claude_code_auto_mode
- Mouse safeguards API：https://mouse.dev/docs/guides/safeguards/
- Continuum safeguards design：https://docs.continuum.lablup.ai/en/guides/claude-code-safeguards-design/

### 3.2 magpie 当前行为

- 本机版本：`magpie 0.1.6250`，二进制 `/home/ping/app/magpie/magpie-cli-linux-arm64`。
- 源码解压：`/home/ping/work/.magpie-src/magpie-main`（tarball，可能不完整，但关键文件在）。
- `internal/gateway/automode.go`：
  - `serverReview(p, asked, body)`：对非 `AutoModeReviewed` 的路由删除 `safeguards` 和 `dangerous-tool-use` beta。
  - `AutoModeReviewed`：只认 Claude 订阅、`api.anthropic.com`、以及 relay 上的 Claude 模型名。
  - `AutoModeAnswered`：只认 Claude 订阅或 `api.anthropic.com`。
- `internal/agent/claude.go`：
  - `claudeReviewEnv = "CLAUDE_CODE_AUTO_MODE_SERVER"`。
  - `writeReview`：Claude Code 能 reach 的模型里只要有一个不能回答 review，就写 `0`；**用户自己写的值会被保留**（当前用户写了 `1`，所以还在）。
  - `claudeReviewed` 检查 catalog、group 成员、fallback、显式模型；插件 provider 不会被 `AutoModeAnswered` 认可。
- provider 插件 `passthrough: true`：
  - 通过 `relayAsSent` / `keepAsSent` 拿到**原始请求字节和 headers**（包括 `safeguards`），只改 `model`；
  - 但插件方案要求所有档位都指向插件 provider，用户已否决这个配置成本；
  - 另外，middleware/hook/masking 改动 body 时 `passthrough` 会被丢弃。
- magpie 的 agent wiring 可能改写 `ANTHROPIC_BASE_URL`；网关放在 Claude Code 前面时要验证这一点（`proxyBase` / drift）。

### 3.3 Codex Auto-review（Guardian）

- Codex 没有 `safeguards` 协议；它用的是**独立的 reviewer subagent**。
- 配置：
  - `approval_policy = "on-request"`
  - `approvals_reviewer = "auto_review"`（旧别名 `guardian_subagent`）
  - `auto_review.policy`（替换默认 policy）
- reviewer：
  - 看到压缩 transcript + 具体 approval request；
  - 可做只读检查；
  - 返回 approve / deny + rationale。
- reviewer 使用**同一个 `model_provider`**（当前 `custom` → magpie），模型来自：
  - 模型目录里的 `auto_review_model_override`，或
  - provider 默认 `codex-auto-review`；
  - 找不到时回退父模型。
- reviewer 默认偏好 **low reasoning effort**；网关可以改写 `reasoning.effort`。
- 另有 `https://api.openai.com/v1/decisions`（ARC / cyber safety）**不走模型 provider**，网关无法拦截。
- 本机 Codex：`0.177.3`，配置 `~/.codex/config.toml`，`model_provider = "custom"`，`base_url = "http://192.168.6.16:3425/v1"`，`wire_api = "responses"`，`model_catalog_url = "http://192.168.6.16:8317/v1/models"`。

参考：
- https://learn.chatgpt.com/docs/sandboxing/auto-review
- https://learn.chatgpt.com/docs/config-file/config-reference
- https://github.com/openai/codex/blob/main/codex-rs/core/src/guardian/reviewer_config.rs
- 源码本地克隆：`/home/ping/work/.codex-src/repo`

### 3.4 oxa 的定位

- `/home/ping/work/oxa` 是**纯协议转换库**（Go / TS / Rust / Python / C++），不是 proxy、不是 router、不做 HTTP 转发。
- 有 SystemOne Jev face（`spec/17-systemone-jev.md`）。
- Rust workspace：`/home/ping/work/oxa/rust`，edition 2024。
- 对 `oxa-guard`：
  - v1 **可以不用 oxa**：下游 magpie 已经做协议转换，网关保持协议原生即可。
  - 需要直连异构 provider（绕过 magpie）时，再引入 oxa 做分类器协议转换。
  - 不要把 `oxa-guard` 做成 oxa 的 fork；它是新服务，oxa 是可选依赖。

---

## 4. 推荐架构

```
Claude Code ──┐
              ├──> oxa-guard (127.0.0.1:3426) ──> magpie (192.168.6.16:3425) ──> provider/group
Codex ────────┘
```

### 4.1 Claude Code adapter

1. 识别 `/v1/messages` body 里的 `safeguards`。
2. 原样转发给下游（认证、header、query、body；是否删除 `safeguards` 取决于下游是否接受；magpie 会自行处理）。
3. 读响应：
   - 非流式：直接读完整 JSON；
   - 流式：透传事件，但**扣住最后一个 `message_delta`** 和 `message_stop`。
4. 收集响应里的 `tool_use`（id / name / input）。
5. 如果没有工具调用：直接放行扣住的事件。
6. 如果有工具调用：向 magpie 发一次非流式 `/v1/messages` 分类请求：
   - `model` = 配置的 `group/automode-safeguards`；
   - system prompt + transcript 预算 + tool calls + `classifier_context` 规则；
   - 要求返回 JSON verdict。
7. 把 verdict 注入 `safeguard_results`：
   - 非流式：响应顶层；
   - 流式：扣住的 `message_delta.delta.safeguard_results`。
8. 放行 `message_delta` / `message_stop`。
9. 分类失败：返回 per-tool `unavailable`（fail-closed），绝不返回 `not_flagged`。

### 4.2 Codex adapter

1. 识别 reviewer 请求：
   - `model` 匹配 `codex-auto-review` / 配置的 reviewer model / 模型目录的 `auto_review_model_override`；
   - 或 body 里出现 `guardian` / `auto_review` / approval request 标记。
2. 改写：
   - `model` → 配置的 `group/automode-safeguards`（或指定 model）；
   - `reasoning.effort` → 配置的 `low` / `none`。
3. 其余原样透传给下游；reviewer 的 approve/deny 由下游模型返回，网关不解析、不注入。
4. 如果 Codex 校验响应里的 model 名，网关需要把响应里的 `model` 改回 Codex 请求的 model（或使用相同的别名）。

### 4.3 透明代理原则

- 不改认证：`Authorization`、`x-api-key`、`anthropic-beta`、`OpenAI-*`、query 全部原样转发。
- 不改无关 body 字段；只改 `model` / `reasoning.effort` / `safeguards` / 注入 `safeguard_results`。
- 不缓冲整个流：Claude Code 只扣最后一个 `message_delta`；Codex 完全不扣。
- 下游错误原样返回；不要伪造成功。
- 未知端点、未知字段默认透传。

---

## 5. 建议的配置

```toml
[server]
listen   = "127.0.0.1:3426"
upstream = "http://192.168.6.16:3425"
stream_idle_timeout = "10m"

[claude_code]
enabled             = true
classifier_model    = "group/automode-safeguards"
classifier_effort   = "none"
timeout             = "30s"
transcript_budget   = 24000
entry_limit         = 2000
tool_result_limit   = 500
fail_closed         = true

[codex]
enabled             = true
reviewer_model      = "group/automode-safeguards"
reviewer_effort     = "low"
reviewer_models     = ["codex-auto-review"]
reviewer_markers    = ["guardian", "auto_review", "approval request"]
```

说明：
- `group/automode-safeguards` 建议**新建**，不要直接复用旧的 `group/claude-auto-mode`（旧组是给旧版 yes/no 分类器调的）。
- 分类器可以是非 Claude 模型；但判定质量/延迟/JSON 稳定性要校准。
- transcript / tool result 会发给分类器模型；README 要写清隐私边界。
- 失败默认 fail-closed。

---

## 6. 命名

推荐：

- 仓库：`github.com/elkpi/oxa-guard`
- 服务/二进制：`oxa-guard`
- 配置：`oxa-guard.toml`
- 模块：`github.com/elkpi/oxa-guard`
- 一句话：**Transparent auto-review gateway for Claude Code and Codex.**

备选：
- `oxa-autoreview`（最直白，偏长）
- `oxa-review`（简洁，但容易被理解成 code review）
- `oxa-safeguard`（偏 Claude Code 术语）
- `oxa-guardian`（贴近 Codex 内部叫法，但容易混淆）
- `autoreview-gateway`（不挂 oxa 品牌）

---

## 7. 未决问题

1. **语言**：Rust vs Go。
   - Rust 静态二进制可行：`aarch64-unknown-linux-musl` + rustls + 无 OpenSSL；需要 musl target/linker。
   - Go 更低风险、开发更快。
2. **oxa 依赖**：v1 不用（推荐）vs 从一开始引入 oxa 做协议转换。
3. **网关位置**：Claude Code/Codex 前面（推荐）vs magpie 后面/provider-level。
4. **Codex reviewer 模型覆盖**：网关改写 `model`/`effort`（推荐）vs 改模型目录 `auto_review_model_override`。
5. **分类器组**：复用 `group/claude-auto-mode` vs 新建 `group/automode-safeguards`（推荐新建）。
6. **隐私预算**：24k / 2k / 500 默认是否接受。
7. **失败策略**：fail-closed 是否接受。
8. **实际链路**：notice 点名的 ocic 不是已确认的项目上游；需要确认实际 Claude Code/Codex 的请求链路。
9. **验收标准与测试环境**：隔离 magpie + mock 下游，还是直接真实链路。

---

## 8. 下一步里程碑

- **M0 抓包/定形**：脱敏抓一份 Claude Code `safeguards` 请求 + 一份 Codex reviewer 请求，确认字段、模型名、SSE 结构。
- **M1 透明代理**：HTTP server + TOML 配置 + auth/header/query 透传 + SSE 透传 + `/healthz` `/readyz` `/metrics`。
- **M2 Codex adapter**：识别 reviewer 请求，改写 `model` / `reasoning.effort`，端到端验证 Codex 0.177.3。
- **M3 Claude Code adapter**：分类器调用、verdict 映射、流式/非流式注入、fail-closed。
- **M4 测试**：mock 下游 + 真实 Claude Code 2.1.346 / Codex 0.177.3；覆盖无工具、多工具、分类器超时、流中断。
- **M5 打包**：systemd/launchd、Docker、配置文档、隐私说明。

---

## 9. 环境与静态构建

- 机器：aarch64，Debian 13，glibc 2.41。
- Rust：`rustc 1.97.1` / `cargo 1.97.1` / `rustup 1.29.0`。
- 已安装 target：`aarch64-unknown-linux-gnu`；**没有** musl target / `musl-gcc` / `cross` / `cargo-zigbuild` / `zig`。
- Rust 静态构建配方：

```bash
rustup target add aarch64-unknown-linux-musl
sudo apt install musl-tools
cargo build --release --target aarch64-unknown-linux-musl

# 或者
cargo install cargo-zigbuild
cargo zigbuild --release --target aarch64-unknown-linux-musl

file target/aarch64-unknown-linux-musl/release/oxa-guard
# statically linked
ldd target/aarch64-unknown-linux-musl/release/oxa-guard
# not a dynamic executable
```

依赖规则：
- TLS 用 `rustls` + `ring`/`aws-lc-rs`，不要 `native-tls` / `openssl`；
- 用 `webpki-roots`（内置 CA）或 `rustls-native-certs`（读系统 CA）；
- SQLite 用 `rusqlite` 的 `bundled`；
- 压缩用 `flate2` 的 `rust_backend`；
- `panic = "unwind"` + 请求级 `catch_unwind`，避免单请求 panic 杀掉网关；
- release profile：`lto = true`、`codegen-units = 1`、`strip = true`。
- musl 静态 DNS 不走 NSS；下游用 IP/localhost 时没问题，用主机名时考虑 `hickory-resolver`。

---

## 10. 安全与隐私

- 不要把任何 API key、Bearer token、`ANTHROPIC_AUTH_TOKEN` 写进仓库、日志或文档。
- 分类器/reviewer 会看到 transcript、工具输入/输出；README 要明确写出数据流。
- 默认 fail-closed；禁止为了“让流程继续”而返回 `not_flagged`。
- 网关只做 review 路由，不执行工具，不替代下游的权限检查。
- 测试用隔离 magpie 配置（`HOME`/`XDG_CONFIG_HOME` 沙箱）+ mock 下游，不要直接打真实生产链路。

---

## 11. 参考链接汇总

- Claude Code：
  - https://code.claude.com/docs/en/auto-mode-classifier-billing
  - https://code.claude.com/docs/en/llm-gateway-protocol
  - https://code.claude.com/docs/en/permission-modes#server-side-classifier-review
- magpie：
  - https://usemagpie.ai/docs/zh/plugins
  - https://github.com/yetone/magpie/issues/9543
  - https://github.com/yetone/magpie/issues/3271
  - https://github.com/yetone/magpie/blob/main/internal/gateway/automode.go
  - https://github.com/yetone/magpie/blob/main/internal/gateway/plugin_as_sent.go
- Codex：
  - https://learn.chatgpt.com/docs/sandboxing/auto-review
  - https://learn.chatgpt.com/docs/config-file/config-reference
  - https://github.com/openai/codex/blob/main/codex-rs/core/src/guardian/reviewer_config.rs
- 参考实现：
  - https://litellm.vercel.app/docs/claude_code_auto_mode
  - https://mouse.dev/docs/guides/safeguards/
  - https://docs.continuum.lablup.ai/en/guides/claude-code-safeguards-design/

---

## 12. 新会话怎么开始

1. 先读本文件。
2. 确认第 7 节的未决问题（语言、oxa 依赖、网关位置、Codex 覆盖方式、分类器组、隐私预算、失败策略）。
3. 从 M0 开始：抓一份脱敏的 Claude Code `safeguards` 请求和 Codex reviewer 请求，确认协议细节。
4. 再决定 M1 的技术栈和目录结构；不要在未确认协议前写大量代码。
