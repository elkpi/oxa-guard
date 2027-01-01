# oxa-guard

透明 auto-review 网关：放在 Claude Code / Codex / DeepSeek Harness 与下游 magpie（或任意 LLM gateway）之间。

- **Claude Code**：识别 `/v1/messages` 的 `safeguards`，在主响应里补齐 `safeguard_results`。
- **Codex**：识别 auto-review reviewer 请求，改写 `model` / `reasoning.effort`。
- **DeepSeek Harness**：识别官方 Auto review 的 `REVIEW_POLICY` system prompt，改写 `model` / reasoning。
- 认证、模型、路由、header、query 全部透传给下游。

## 先读

- [docs/specs/README.md](docs/specs/README.md)：规范索引（**唯一规范来源**）。
- [HANDOFF.md](HANDOFF.md)：历史交接背景；与 `docs/specs/` 冲突时以规范为准。

## 工作约定

- 回复使用中文。
- 不打印、不提交任何密钥（API key、Bearer token、`ANTHROPIC_AUTH_TOKEN` 等）。
- 每个工作单元先定义：输入范围、输出工件、完成条件、验证方式、超时/取消、清理规则。
- 未确认协议前不写大量代码；先做 M0 抓包/定形。
- 若选 Rust，静态构建目标为 `aarch64-unknown-linux-musl`；依赖用 `rustls`，不用 `native-tls` / `openssl`。

## 文档与计划

- 规范文档统一放在 `docs/specs/`，按模块拆分；文件名使用语义化模块名，**不带日期前缀**。
- `docs/specs/README.md` 是规范索引；新增/修改模块必须同步更新索引。
- **实施计划（plan）不记录到仓库**：计划只作为会话临时工件，放在仓库外（如 `/tmp/oxa-guard/plans/`）或仅在对话中维护；不得提交到 `docs/`、`.claude/` 或其他仓库路径。任务完成后清理。
- `CLAUDE.md` 只引用 `AGENTS.md`；项目规范统一在 `AGENTS.md` 维护。
- `HANDOFF.md` 仅保留历史背景，不作为规范来源。

## 版本与发布

- 遵循 SemVer 2.0.0：`MAJOR.MINOR.PATCH`。
- 未正式发布前使用预发布版本 `-rc.N`（例如 `0.1.0-rc.1`），并在 **rc 渠道**完成构建、集成和真实 agent 验证。
- RC 验证通过后提升为正式版本（如 `0.1.0`）；提升阶段不再改代码。
- 0.x 阶段允许 API 调整；破坏性变更提升 MINOR；1.0 之后破坏性变更提升 MAJOR。
- Git tag、二进制版本、容器镜像 tag 必须一致：`v0.1.0-rc.1` / `v0.1.0`。

## 目录结构

```
oxa-guard/
├── AGENTS.md              # 项目规范（本文件）
├── CLAUDE.md              # 仅 @AGENTS.md
├── HANDOFF.md             # 历史交接背景
├── docs/
│   ├── specs/             # 规范，按模块拆分
│   └── captures/          # M0 脱敏抓包记录
├── src/                   # Rust 实现（待开始）
├── tests/
└── scripts/
```
