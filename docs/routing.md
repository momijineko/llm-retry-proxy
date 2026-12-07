# 多上游路由

[返回 README](../README.md)

通过 `EXTRA_UPSTREAMS` 按**请求路径前缀**在单个代理实例内分流多个上游：命中前缀时**剥离前缀**后转发，未命中前缀的合法 API 请求走默认 `UPSTREAM_URL`。

## 路径放行规则

- 去掉前缀后，仅放行已知 API 路径（Chat、Responses、Messages、Models、Images、Audio、Embeddings、Files 及 `/v1/sub2api/billing`）。
- 未匹配的管理页子路径、浏览器导航请求（`Sec-Fetch-Mode: navigate` / `Accept: text/html`）及其他未知路径均在本地直接返回 `404`，不转发上游。

## 配置格式与示例

```env
EXTRA_UPSTREAMS=prefix|url|provider,prefix|url|provider,...
```

- `prefix`：路径前缀（如 `/anthropic`），**长前缀优先匹配**。
- `url`：上游根地址，不带尾斜杠。
- `provider`：统计面板用的供应商标签；留空则取去掉斜杠的 `prefix`。

```env
UPSTREAM_URL=https://maas-coding-api.cn-huabei-1.xf-yun.com/v2
PROVIDER=xfyun
EXTRA_UPSTREAMS=/anthropic|https://api.anthropic.com|anthropic,/gemini|https://generativelanguage.googleapis.com|gemini
```

| 客户端请求 | 匹配路由 | 实际转发到 |
|---|---|---|
| `POST /chat/completions` | 默认 | `https://.../v2/chat/completions` |
| `POST /anthropic/v1/messages` | `/anthropic` | `https://api.anthropic.com/v1/messages` |

## 路由与号池能力的关系

- 先按原始路径匹配唯一上游并剥离前缀，再由号池根据剩余路径和模型筛选兼容 Key；**重试期间不会切换到其他 `EXTRA_UPSTREAMS` 上游**。
- 当在线同步池启用了结构化能力时，未找到兼容分组会直接返回 `403`，不会回落到同池的其他平台。
