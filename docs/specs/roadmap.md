# 路线图与验收

## 1. 里程碑

| 里程碑 | 内容 | 完成条件 |
|---|---|---|
| M0 | 抓包/定形 | [testing.md](testing.md) 的 M0 清单完成，文档更新 |
| M1 | Rust skeleton + config + transparent proxy + models 透传 + health/metrics | 本地 `cargo run`；`curl` 验证 header/query/body 透传；`/healthz` `/readyz` `/metrics` 可用 |
| M2 | 双表示流水线：oxa decode、route 匹配、同 face patch、跨 face 转换 | 三 face mock upstream 集成测试通过；loss 记录可见 |
| M3 | dsh + Codex guards | dsh/Codex fixture 测试通过；真实 agent 验证 model/reasoning 改写 |
| M4 | Claude safeguards adapter + classifier + SSE 注入 | Claude Code 端到端通过：notice 消失、flagged 拒绝、not_flagged 放行、超时 fail-closed |
| M5 | 测试与真实链路 | mock + 真实 Claude Code / Codex / dsh；SSE 中断、多工具、分类器超时覆盖 |
| M6 | 打包与文档 | 静态二进制、systemd/launchd、Docker、README、隐私说明 |
| M7 | Codex Responses WebSocket（NativeWs 优先，HttpSse 降级） | M0 C01–C08 verified；WS 规划/状态机/HTTP 转换/集成/观测测试通过；真实 Codex 原生与 HTTP-only 上游验证通过 |

## 2. 验收总则

- **透明性**：除 guard 注入/改写字段外，请求与响应 byte-for-byte 一致；未知字段保留。
- **正确性**：Claude verdict 注入位置正确；dsh/Codex model 改写正确；路由表可预测。
- **安全性**：默认 fail-closed；日志无密钥；无递归分类器。
- **性能**：非 guard 路径不缓冲 body；guard 路径只在最后扣一个 `message_delta`。

## 3. 版本与发布

- SemVer 2.0.0；首个正式版本 `0.1.0`（RC 渠道：`0.1.0-rc.1`）。
- RC 渠道验证通过后提升为 `0.1.0`；提升不改代码。
- 具体发布流程见 `AGENTS.md`。

## 4. 未决问题

1. **Claude 分类器协议**：分类器 prompt、输出 JSON schema、Claude Code 对 `safeguard_results` 的接受条件需要 M0 实测；`gpt-luna` 是否能稳定输出严格 JSON 需校准。
2. **dsh 版本**：`REVIEW_POLICY` 文案可能随版本变化；需要锁定支持的 dsh 版本，并在配置中允许前缀列表。
3. **Codex 响应 model 校验**：需要 M0 确认；若 Codex 不校验，`restore_response_model` 可默认 false 以减少改写。
4. **模型目录**：v1 纯透传；是否需要 v1.1 就做受控目录（context window 修复）待定。
5. **实际链路**：默认下游与 Codex catalog 地址需在部署时确认；上线前确认。
6. **隐私预算**：24k / 2k / 500 字符默认是否接受；分类器看到 transcript 的合规边界。
7. **Gemini**：dsh 若使用 Gemini provider，v1 只透传、不识别 review；是否需要在 v1 覆盖。
8. **部署形态**：单机 loopback vs 局域网；TLS 终止位置；systemd/launchd 还是容器。
9. **Codex Reviewer 模型目录**：默认已通过 `codex_catalog_inject` 在网关侧内存注入 `codex_catalog_model` 解决（需 Codex 配置 `model_catalog_url` 指向网关 `/v1/models`，见 [models.md](models.md)）。可选后续方向：对不配置 `model_catalog_url` 的场景是否基于受控 metadata（`x-openai-subagent = guardian`）扩展识别，待独立评审。

## 5. 验收清单

- [ ] 非 guard 请求的 header/query/body 未知字段完全保留。
- [ ] `/v1/models` 透传可用，Codex catalog 路由可用。
- [ ] Claude Code notice 消失；危险工具被 flag；正常工具放行；分类器超时被拒。
- [ ] dsh 官方 auto-review 请求被改写，decision 正常解析。
- [ ] Codex reviewer 请求被改写，Codex 接受响应。
- [ ] 跨协议转换（messages ↔ responses ↔ chat）至少有集成测试覆盖。
- [ ] 日志无密钥；默认 fail-closed；无递归分类器。
- [ ] Codex Responses WebSocket：原生 WS 保留 101 metadata、预热/续接/中断；上游不支持 WS 时保持下游 WS 并降级 HTTP/SSE；previous ID 不进 HTTP 上游；消息限制/并发/关闭/背压/观测与隐私通过测试。
