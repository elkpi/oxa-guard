# 架构

## 1. 组件图

```
                    ┌─────────────────────────────────────────────┐
                    │                oxa-guard                    │
                    │                                             │
 Claude Code ──────▶│  HTTP server (axum/hyper)                   │
 Codex       ──────▶│    │                                        │
 dsh         ──────▶│    ▼                                        │
                    │  路由匹配（route table）                     │
                    │    │                                        │
                    │    ▼                                        │
                    │  请求分析（oxa raw decode → IR）             │
                    │    │                                        │
                    │    ▼                                        │
                    │  Guard 判定（Claude / dsh / Codex / 无）     │
                    │    │                                        │
                    │    ▼                                        │
                    │  上游请求构造                                │
                    │    ├─ 同协议 + 无改写 → 原始字节透传         │
                    │    ├─ 同协议 + 有改写 → 原始 JSON patch      │
                    │    └─ 跨协议 → oxa IR → target face         │
                    │    │                                        │
                    │    ▼                                        │
                    │  上游 HTTP 客户端（reqwest + rustls）        │
                    │    │                                        │
                    │    ▼                                        │
                    │  响应处理                                    │
                    │    ├─ 原始/SSE 透传                         │
                    │    ├─ 同协议 patch（Claude verdict 注入）    │
                    │    └─ 跨协议 → oxa IR → source face          │
                    └─────────────────────────────────────────────┘
                                      │
                                      ▼
                              下游网关（magpie 等）
```

## 2. 双表示

**Wire 表示**（永远可用）：

- 原始 HTTP method / path / query / headers / body bytes。
- 用于无 guard 的透传、未知路径、非 Codex 目录请求的 `/v1/models`、错误响应透传。
- SSE 用 `oxa-sse::Frame` 表示帧，网关只在需要时解析 `data`。

**IR 表示**（需要语义时）：

- 用对应 face 的 `decode_request_json` / `decode_response_json` / `StreamDecoder::feed_json` 得到 `IrRequest` / `IrResponse` / `Event`。
- 用于：
  - 提取 `model`、system prompt、消息角色、工具调用；
  - 判断是否为 dsh `REVIEW_POLICY`；
  - 跨协议转换。
- IR 是**只读语义视图**；需要修改 body 时优先回到 Wire 表示定点 patch。

## 3. 请求生命周期

1. 接收请求，记录 method/path/query/headers/body。
2. 路径分类：
   - `/v1/messages` → `anthropic_messages`
   - `/v1/responses` → `openai_responses`
   - `/v1/chat/completions` → `openai_chat_completions`
   - `/v1/models`、`/v1/models/{id}` → `models`
   - 其他 → `unknown`
3. 对 LLM 路径，读取 body（上限 `max_body_bytes`，默认 32 MiB）；对 models/unknown 路径，默认流式透传、不读入内存（例外：开启 `codex_catalog_inject` 时的 Codex 目录 GET 请求走上游目录拉取并在内存中注入 reviewer 模型，响应 body 有界读入内存处理）。
4. 按 `priority` 顺序匹配 route。
   - 只有 path/header 条件的 route 无需解析 body。
   - 含 `model`、`system_prefix`、`json_field` 条件的 route 需要解析 body；解析失败则不匹配。
5. 选定 route 后得到 `RoutePlan`：
   - `upstream`、`source_face`、`target_face`、`path_rewrite`；
   - `action`（passthrough）或 `guard`（claude_safeguards / dsh_review / codex_review）；
   - `model_override`、`reasoning_override`、`response_model_policy`；
   - `on_error`。
6. 执行 guard 的**请求侧**动作：
   - Claude：提取 `safeguards` / `classifier_context`；按配置决定是否从上游请求中移除 `safeguards` 和 beta header。
   - dsh：确认 `REVIEW_POLICY`，计算要改写的 `model` / reasoning。
   - Codex：确认 reviewer 模型，计算要改写的 `model` / reasoning。
7. 构造上游请求：
   - 同 face 且无改动：原始 body 直接转发。
   - 同 face 且有改动：对 `serde_json::Value`（`arbitrary_precision`）做定点 patch 后序列化。
   - 跨 face：`IrRequest` → 目标 face `encode_request_json`。
   - header：复制除 hop-by-hop 外的全部 header；`Host` 替换为上游 host；移除 `Content-Length`（重新计算）；guarded 路径移除 `Accept-Encoding`，避免压缩影响解析。
8. 发送上游，处理响应：
   - 非流式 JSON：读完整 body（上限可配），执行响应侧 guard，再返回。
   - SSE：按帧转发；guard 决定是否扣住最后 `message_delta` / `message_stop`。
   - 其他 content-type：原始流式透传。
9. 记录指标和日志（不含 body/auth）。

## 4. 响应生命周期（按 guard）

| Guard | 流式处理 | 非流式处理 |
|---|---|---|
| 无 | 逐帧透传 | 原始字节透传 |
| `dsh_review` | 逐帧透传；可选 patch response model | 原始 JSON 透传；可选 patch `model` |
| `codex_review` | 逐帧透传；可选 patch `response.created` / `response.completed` 等事件里的 `model` | 原始 JSON 透传；可选 patch `model` |
| `claude_safeguards` | 扣住最后一个 `message_delta` 与 `message_stop`；收集 tool_use；分类后 patch `delta.safeguard_results`；放行 | 读完整 JSON；收集 tool_use；分类后 patch 顶层 `safeguard_results`；返回 |

## 5. 协议转换

- 请求：`source face raw → decode_request_json → IrRequest → target face encode_request_json → target raw`。
- 非流式响应：`target raw → decode_response_json → IrResponse → source face encode_response → source raw`。
- 流式响应：`target SSE frames → target StreamDecoder::feed_json → Event → source StreamEncoder::apply → source SSE frames`。
- 转换的 loss 列表：
  - 记录到日志/metrics（`conversion_loss_total`）；
  - 配置 `fail_on_loss = ["..."]` 时，命中指定 reason 返回错误而不是静默降级；
  - 默认只记录，不阻断。
- 转换后仍要在 source face 上做 guard 注入（例如 Claude 的 `safeguard_results`），因为 oxa IR 不承载 provider 扩展。
- Gemini：v1 仅透传，不参与 guard 与转换；后续可加 `oxa-gemini`。

## 6. Guard 公共失败策略

| 场景 | 默认行为 | 可配置 |
|---|---|---|
| Claude 分类器超时/报错/输出非法 | per-tool `unavailable`，Claude Code 拒绝动作 | `fail_closed = false` 时改为 `not_flagged`（不推荐） |
| Claude 主响应本身错误 | 原样透传，不注入 | 无 |
| dsh review 改写失败（model 字段不存在等） | `on_error = "fail"` 返回 502，防止错误模型被使用 | `passthrough` |
| Codex review 改写失败 | 同上 | 同上 |
| 跨协议转换失败 / 结构错误 | 返回 502，并记录 loss/error | 无 |
| 上游连接失败 | 502，不伪造成功 | 无 |

## 7. 透明代理原则

- 认证默认透传：`Authorization`、`x-api-key`、`anthropic-beta`、`OpenAI-*`、query 默认原样转发；仅当 upstream 配置了 `api_key` 或认证 `headers` 时替换为该网关侧认证（不透传客户端 AK）。
- 不改无关 body 字段；只改 `model` / `reasoning` / `safeguards` / 注入 `safeguard_results`（例外：模型目录响应按 `models.md` 注入 `codex_catalog_model` 目录条目，不改动上游已有模型条目）。
- 不缓冲整个流：Claude Code 只扣最后一个 `message_delta`；dsh / Codex 不扣。
- 下游错误原样返回；不伪造成功。
- 未知端点、未知字段默认透传。

## 8. WebSocket 路径

- `/v1/responses` 的 `Upgrade: websocket` 在读取 HTTP body 前分流到 WS handler；普通 HTTP/SSE 请求路径保持不变。
- 握手先做静态候选路由规划，要求唯一 ConnectionKey（upstream + rewrite_path + query）；不唯一或跨 face/不支持的 guard 返回 `426`。
- 上游 `supports_websockets = true` 时先尝试原生 WS 握手；`101` 进入 NativeWs 并把上游 101 端到端 metadata 合并到下游 101。上游明确不支持状态或配置 `supports_websockets = false` 时进入 HttpSse，由网关本地接受下游 `101`。
- 每条完整 `response.create` 再执行完整 route 匹配、ConnectionKey 校验、`codex_review` / `dsh_review` 改写和响应 `response.model` 白名单 patch；不缓存 transcript，不自动重放。
- HttpSse 中 `generate = false` 本地模拟空输出预热；`previous_response_id` 返回 `previous_response_not_found` 让 Codex 全量重试；`response.interrupt` 取消 HTTP 传输并以 `response.interrupt.accepted` + `response.incomplete(reason=interrupted)` 结束。
- 具体协议、限制、指标与已知限制见 [websocket.md](websocket.md)。
