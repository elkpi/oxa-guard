# 概览

## 1. 结论摘要

oxa-guard 是**透明 auto-review 网关**。它在不改动 agent 与下游网关的前提下，做三件事：

1. **Claude Code**：识别 `/v1/messages` 请求里的 `safeguards`，读主响应、调用分类器、在非流式顶层或流式最后一个 `message_delta` 注入 `safeguard_results`。
2. **DeepSeek Harness（dsh）**：识别官方 Auto review 的 `REVIEW_POLICY` system prompt，按路由表改写 `model`（可选 reasoning），其余透传。
3. **Codex**：按请求 `model` 命中 reviewer 模型（默认 `codex-auto-review`）识别 Guardian 请求，改写 `model` / `reasoning.effort`，其余透传。

同时：

- 同协议请求默认**原始字节透传**；需要改写时只在原始 JSON / SSE 上定点 patch，不重新编码整个 body，保留未知字段和工具输入原文。
- **协议转换从 v1 就是一等能力**：请求/响应可在 Chat Completions、Responses、Anthropic Messages 三个 face 之间经 oxa IR 转换；同协议时走快路径，不因后续增加转换而重写架构。
- **models 先透传**：`/v1/models`、`/v1/models/{id}` 按路由指向 model catalog upstream；后续受控目录（过滤、别名、context window）加在这一层。
- **自动审核的路由完全由 route 表控制**：Claude / dsh / Codex 的 review 请求可以分别指定下游、目标协议、目标模型、reasoning 和失败策略。

一句话：**Transparent auto-review gateway for Claude Code, Codex and DeepSeek Harness.**

## 2. 目标

1. 透明：认证、模型、路由、header、query、未知 body 字段全部透传；下游错误原样返回。
2. 覆盖 Claude Code、Codex、dsh 的 auto-review，消除 Claude Code 的 "this session isn't eligible because your requests go through ..." notice。
3. 自动审核路由可控：按 agent / 协议 / 模型选择下游、目标模型、reasoning。
4. 协议转换是架构内的一等能力，不是 v1 后面的补丁。
5. 单文件静态二进制，`aarch64-unknown-linux-musl`，rustls，不依赖 OpenSSL。
6. 默认 fail-closed；分类器失败不伪装成 `not_flagged`。

## 3. 非目标

- 不做 provider 负载均衡、账号池、密钥管理、fallback；这些由下游网关负责。
- 不替代下游的权限检查，不执行工具。
- 不拦截 `api.openai.com/v1/decisions` 这类不走模型的 ARC/cyber safety 请求。
- v1 不做受控模型目录（只做透传 + 路由）；Gemini 仅透传。
- 不做 Web UI；配置即 TOML。

## 4. 反目标（做到就算失败）

- 为了"让流程继续"在分类器失败时返回 `not_flagged`。
- 把整个 SSE 流缓冲到内存再转发；或把整个请求 body 重新序列化导致未知字段丢失。
- 让辅助的分类器请求再次进入 guard 路由，形成递归。
- 在日志、错误信息、指标标签中泄露 API key、Bearer token、Authorization header 或完整 body。

## 5. 已确认事实

### 5.1 Claude Code server-side review

- 请求：`POST /v1/messages`，body 顶层带 `safeguards`，header 带 `anthropic-beta: dangerous-tool-use-2026-09-03`。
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

- 失败：per-tool `{ "type": "unavailable", "reason": "timeout" | "truncated" | "error" | ... }`，Claude Code 按 fail-closed 拒绝该动作。
- `CLAUDE_CODE_AUTO_MODE_MODEL` 只影响旧版本地分类器，不能把主请求改到别的模型。

### 5.2 Codex Auto-review（Guardian）

- 没有 `safeguards` 协议；使用独立 reviewer subagent。
- reviewer 走同一个 `model_provider`（当前 `custom` → magpie），模型来自模型目录：当 `model_catalog_url` 指向本网关 `/v1/models` 时，oxa-guard 默认通过 `codex_catalog_inject` 在内存中注入 `codex-auto-review`（见 [models.md](models.md)）；也可由模型目录的 `auto_review_model_override` 指定。
- reviewer 默认偏好 low reasoning effort。
- `https://api.openai.com/v1/decisions`（ARC / cyber safety）不走模型 provider，网关无法拦截。
- 已验证 Codex `0.177.3`：`model_provider = "custom"`，`base_url = "http://127.0.0.1:3425/v1"`，`wire_api = "responses"`，`model_catalog_url = "http://127.0.0.1:8317/v1/models"`（当时指向独立 catalog 服务）。
- 已验证 Codex `0.180.0`（WS 与模型目录注入）：`base_url = "http://127.0.0.1:3426/v1"`（本网关）、`supports_websockets = true`、`model_catalog_url = "http://127.0.0.1:3426/v1/models"`（由本网关内存注入 `codex-auto-review`，无需独立 catalog 服务）。

### 5.3 DeepSeek Harness Auto review（dsh）

官方插件：`deepseek-ai/deepseek-harness` 的 `packages/experimental/auto-review`。

- 每次原生工具调用 / PTC inner call 前，用**当前 agent 的 provider/model** 额外发一次**流式**请求。
- system prompt 固定以字面量 `REVIEW_POLICY` 开头；消息序列为：system `REVIEW_POLICY`、cwd 环境、按序保留的 Session 条目、最后的 pending tool call。
- 响应要求：零个或多个 reasoning block，后跟**恰好一个**严格 JSON text block：
  - `{"risk":"low","decision":"allow"}`
  - `{"risk":"medium","decision":"allow"}` / `{"risk":"medium","decision":"deny","reason":"..."}`
  - `{"risk":"high","decision":"deny","reason":"..."}`
- 解析失败 / 技术失败：`AUTO_REVIEW_FAILED`，fail-closed。
- **官方插件没有独立 reviewer model 配置**；`purpose: 'auto-review'` 只是 harness 内部元数据，不会作为 HTTP header 发出。线上唯一可靠识别标记是 system prompt 的 `REVIEW_POLICY` 前缀。
- dsh 的 provider 支持 `openai-completions`、`openai-responses`、`anthropic-messages`、Gemini。v1 覆盖前三种的 review 识别；Gemini 仅透传。
- 第三方 dsh-auto-review 插件可能自己配置 `reviewer.baseURL` / `model`；那类请求按普通透传处理。

### 5.4 oxa 能力边界

- oxa 是**纯协议转换库**：不是 proxy、不监听端口、不转发 HTTP、不做路由、不做认证、没有模型知识。
- Rust workspace 提供：
  - `oxa-ir`：IR 类型、JSON codec、事件流 invariant checker、loss 记录；
  - `oxa-chatcompletions` / `oxa-responses` / `oxa-anthropic`：三个 face 的 request/response 编解码与 streaming `StreamDecoder` / `StreamEncoder`；
  - `oxa-sse`：字节级 SSE frame 的 `Frame` / `Decoder` / `encode`；
  - `oxa-modelmap`：调用方提供的精确匹配模型改名表。
- raw JSON 入口：`decode_request_json(raw, &Config)` / `decode_response_json(raw, &Config)`；流式 decoder 支持 `feed_json(raw)`。
- oxa 明确要求业务侧在**原始输入**上做准入检查；IR 是受限投影，不保证未知字段、provider 扩展和运行时 error event 的完整回放。
- 结论：**oxa 做协议词汇和转换，oxa-guard 自己做 HTTP transport、认证透传、guard 判定、SSE 扣帧和原始 JSON patch。**

## 6. 方案比较与选择

### 6.1 整体架构

| 方案 | 内容 | 取舍 |
|---|---|---|
| A. 纯透传 | 不做 guard，只转发 | 无法消除 notice，无法改 reviewer 模型；否决 |
| B. 每个 agent 一个专用代理 | Claude/Codex/dsh 各写一套 | 代码重复、路由和配置分裂；否决 |
| C. 双表示流水线（选中） | Wire 原始字节 + oxa IR 语义层；同协议快路径、必要时转换 | 透明与可维护性最好；需要维护一层流水线 |
| D. 全量 IR round-trip | 所有请求都 decode→IR→encode | 丢失未知字段/扩展、无法保证透明；否决 |

**选择 C。** 理由：guard 需要读 body，协议转换需要结构化表示；但透明代理要求未知字段和原始工具输入不被重写。双表示让两者共存：能用原始字节就用原始字节，只有需要跨协议时才走 oxa IR 全量转换。

### 6.2 模型目录

| 方案 | 内容 | 取舍 |
|---|---|---|
| A. 纯透传（选中 v1） | `/v1/models` 按路由转发到 catalog upstream | 简单、先跑通；无法改列表 |
| B. 受控目录 | 网关维护逻辑模型表、过滤、别名、元数据 | 精确控制，但 v1 复杂度高 |
| C. 先 A 后 B（选中） | v1 透传；配置和路由预留 catalog/alias 层 | 不阻塞主链路，后续增量 |

### 6.3 语言与依赖

用户已决定：**Rust + oxa Rust 库**。不选 Go，不引入 oxa 的 Go/TS/Python 实现。

## 7. 核心决策

| 决策 | 结论 |
|---|---|
| 语言 | Rust |
| 协议库 | oxa Rust：`oxa-ir` / `oxa-anthropic` / `oxa-responses` / `oxa-chatcompletions` / `oxa-sse` / `oxa-modelmap` |
| 架构 | 双表示流水线：Wire 原始字节 + oxa IR 语义层 |
| 协议转换 | v1 即为一等能力，同协议走快路径，跨协议走 IR→face |
| 部署位置 | `agent -> oxa-guard -> 任意 chat/responses/messages 下游网关` |
| models | v1 纯透传，按 route 选择 catalog 上游；受控目录后续再加 |
| 自动审核路由 | 独立 route 表控制 upstream / target face / model / reasoning |
| 失败策略 | 默认 fail-closed，可配置 |
