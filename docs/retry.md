# 重试与竞速模式

[返回 README](../README.md)

## 重试行为

- **触发条件**：默认仅重试 `RETRY_STATUS_CODES`（`503,502,504,524,529,429`）与连接/网络异常；其余状态码（如 200、JSON 400、401）原样透传。例外：号池请求收到 `text/html` 的 400（多为网关/CDN 故障）会熔断当前 Key 并切换分组。开启 `RETRY_BROAD=on` 后，5xx、429、401/403 与网络异常均触发重试/换 Key。
- **429 退避**：使用 `RETRY_INTERVAL_429`（默认 5s），默认开启指数退避（`RETRY_BACKOFF_429=true`，`5→10→20→40→60s`，含 ±20% 抖动）；若上游返回 `Retry-After`，取 `max(Retry-After, 退避值)`，可用 `RETRY_AFTER_MAX` 封顶。
- **非 429 退避**：使用 `RETRY_INTERVAL`（默认 1s），`RETRY_BACKOFF=true` 时开启指数退避（上限 `RETRY_BACKOFF_MAX`）。收到 429 与非 429 会互相重置对方的退避计数。
- **SSE 流式响应**：仅在收到响应头之前重试；一旦开始流式输出，中途断流不再重试。Responses 流会检查是否以 `response.completed` / `response.incomplete` 结束，SSE 内仅明确 `401/403/429` 会熔断 Key。
- **Responses 首响超时**：整笔请求等待响应头上限 `RESPONSES_HEADER_TIMEOUT`（默认 120s）；流式号池请求（请求体 ≤ `RESPONSES_ATTEMPT_HEADER_TIMEOUT_BODY_LIMIT` 默认 1 MiB）单个 Key 还有短上限 `RESPONSES_ATTEMPT_HEADER_TIMEOUT`（默认 15s），超时仅在本请求内换 Key，不写全局熔断。
- **上限与取消**：客户端断开时立即取消全部在飞请求；达到 `MAX_RETRIES` 返回 503 JSON（`0` = 无限重试）。

## 竞速模式（`HEDGE_MODE`）

号池请求固定串行（`off`），普通请求可选：

| 模式 | 并发策略 | 命中速度 | 上游压力 |
|---|---|---|---|
| `off` | 串行，每次 1 个 | 最慢 | 最低 |
| `race` | 每轮并发 `MAX_CONCURRENT` 个，先 200 者胜 | 最快 | 最高 |
| `stagger` | 按间隔交错补发，上限 `MAX_CONCURRENT` 个在飞 | 中等 | 中等 |

> **可用率口径**：**上游可用率** = 首次尝试即成功占比（`retries==0 && final_status<400`）；**下游可用率** = 重试后最终成功占比（`final_status<400`）。
