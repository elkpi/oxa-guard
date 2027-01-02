# 参考资料

## 1. Claude Code

- https://code.claude.com/docs/en/auto-mode-classifier-billing
- https://code.claude.com/docs/en/llm-gateway-protocol
- https://code.claude.com/docs/en/permission-modes#server-side-classifier-review

## 2. Codex

- https://learn.chatgpt.com/docs/sandboxing/auto-review
- https://learn.chatgpt.com/docs/config-file/config-reference
- https://developers.openai.com/codex/config-reference
- https://developers.openai.com/api/docs/guides/websocket-mode?site_locale=en
- https://developers.openai.com/api/reference/resources/responses/websocket-events
- https://developers.openai.com/api/reference/resources/responses/methods/cancel
- https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/codex-api/src/common.rs
- https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/codex-api/src/endpoint/responses_websocket.rs
- https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/codex-api/src/sse/responses.rs
- https://github.com/openai/codex/blob/main/codex-rs/core/src/guardian/reviewer_config.rs
- [M0 Codex WebSocket capture](../captures/codex-websocket.md)

## 3. DeepSeek Harness

- https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/experimental/auto-review/README.md
- https://deepseek-harness.github.io/deepseek-harness/en/guide/providers
- https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/deepseek-llm-api-wire-extensions.md

## 4. oxa

`oxa` 仓库内的参考文件：

- `README.md`
- `spec/00-scope-and-architecture.md`
- `spec/03-model-handling.md`
- `rust/README.md`

## 5. 参考实现

- https://litellm.vercel.app/docs/claude_code_auto_mode
- https://mouse.dev/docs/guides/safeguards/
- https://docs.continuum.lablup.ai/en/guides/claude-code-safeguards-design/
