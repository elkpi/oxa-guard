# oxa-guard 规范

- 状态：已批准（v1 设计）
- 目标版本：`0.2.0`
- 规范集版本：`0.2.0`

本目录是 oxa-guard 的**唯一规范来源**。

## 模块索引

| 文件 | 内容 |
|---|---|
| [overview.md](overview.md) | 背景、目标、非目标、方案选择、核心决策 |
| [architecture.md](architecture.md) | 双表示流水线、请求/响应生命周期、协议转换 |
| [routing.md](routing.md) | route 表、匹配规则、防递归 |
| [websocket.md](websocket.md) | Codex Responses WebSocket、NativeWs / HttpSse、预热与中断 |
| [guard-claude-safeguards.md](guard-claude-safeguards.md) | Claude Code `safeguards` adapter |
| [guard-dsh-review.md](guard-dsh-review.md) | DeepSeek Harness `REVIEW_POLICY` adapter |
| [guard-codex-review.md](guard-codex-review.md) | Codex `codex-auto-review` adapter |
| [models.md](models.md) | `/v1/models` 透传与 Codex 模型目录内存注入 |
| [configuration.md](configuration.md) | 完整 TOML 配置示例与字段说明 |
| [runtime.md](runtime.md) | Rust 工程结构、依赖、错误处理、安全、可观测性 |
| [testing.md](testing.md) | 测试策略、M0 抓包清单、真实 agent 验证、覆盖率与增量覆盖率 |
| [roadmap.md](roadmap.md) | 里程碑、验收标准、未决问题 |
| [references.md](references.md) | 外部文档与参考资料 |

## 规范维护约定

- 规范按模块拆分；文件名使用语义化模块名，**不带日期前缀**。
- 新增/修改模块时同步更新本索引。
- 规范与实现冲突时，先改规范再改实现；紧急修复后补规范。
- 版本号与发布渠道遵循 `AGENTS.md` 的 SemVer / RC 约定。
