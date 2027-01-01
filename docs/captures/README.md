# M0 抓包记录

本目录存放 M0 阶段的脱敏抓包记录，用于确认 Claude Code、Codex、DeepSeek Harness 的协议细节。

## 规则

- 每个抓包一个文件或一个子目录，使用语义化名称，不带日期前缀。
- 必须脱敏：不得保留 `Authorization`、`Cookie`、`x-api-key`、令牌、完整 cwd/home、用户路径、密钥。
- 抓包只用于设计确认，不进入生产配置，不作为长期运行数据。
- 每个抓包文件顶部注明：来源 agent / 版本、请求路径、采集方式、脱敏项。

## 预期清单

- `claude-safeguards-request.*`：Claude Code `safeguards` 请求
- `claude-main-response-stream.*`：Claude Code 流式主响应
- `codex-reviewer-request.*`：Codex reviewer 请求
- `dsh-review-request.*`：DeepSeek Harness `REVIEW_POLICY` 请求
- `models-catalog.*`：下游模型目录响应
