# llm-retry-proxy

面向 LLM API 的本地反向代理转发工具：透明透传请求、响应与 SSE 流，在上游临时过载或限流时自动重试，并支持多上游路由、号池故障转移、JSONL 日志与可视化分析。

- **单上游用户**：将客户端 API 地址改为 `http://127.0.0.1:8080`，鉴权与请求体不变；遇到 `503`、`429` 等错误自动等待重试。
- **中转站 / 多 Key 用户**：配置 `KEY_POOL_FILE=key_pool.csv` 或在线同步号池（`/key-pools`），遇到异常自动冷却当前 Key 并切换下一个可用 Key。

> 仅推荐使用串行轮询请求，慎用竞速模式（高并发压测上游可能导致封号或经济损失）。

## 核心特性

- 通用反向代理与 SSE 流式透传（重试仅发生在首字节前），响应头附带 `X-Forward-Attempts`
- `503/502/504/529/429` 自动重试（固定间隔、指数退避、`Retry-After`）与最大重试保护
- 多上游前缀路由（`EXTRA_UPSTREAMS`）、号池多 Key 降级与在线同步（Sub2API / AIHub / New API）、按端点与模型能力选路
- Responses → Messages 协议翻译：Claude 分组也能接 Codex 等 Responses 客户端（HTTP 与 WS 桥接均生效）
- Codex Responses WebSocket 双向桥接（`SSE2WS_MODE=bridge`）
- 按天 JSONL 明细日志、DLP 脱敏拦截、可视化分析面板（`/stats`、`/logs`、`/requests`、`/settings`）

## 快速开始

### 一键脚本

| 平台 | 运行方式 |
|---|---|
| Windows (CMD) | 双击或运行 `setup.bat` |
| Windows (PowerShell) | `powershell -ExecutionPolicy Bypass -File setup.ps1` |
| Linux / macOS | `bash setup.sh` |

### 手动启动

```bash
pip install -r requirements.txt
cp .env.example .env
# 按需编辑 .env 中的 UPSTREAM_URL、LISTEN_PORT 等
python main.py
```

调用示例（仅将上游 host 换为本地代理，路径与鉴权保持不变）：

```bash
curl http://127.0.0.1:8080/chat/completions \
  -H "Authorization: Bearer YOUR_KEY" -d @req.json
```

### Docker Compose

```bash
cp .env.example .env          # 国内无代理环境可用 .env.cn.example
docker compose up -d --build
```

> 仅在 Linux 旧内核（如 3.10）+ Docker 19 出现 `can't start new thread` 时叠加兼容模板：`docker compose -f compose.yaml -f compose.legacy.yaml up -d --build`。

## 常用配置速览

| 变量 | 默认值 | 说明 |
|---|---|---|
| `UPSTREAM_URL` | 讯飞 Coding Plan | 默认上游地址，不带尾斜杠 |
| `LISTEN_PORT` | `8080` | 监听端口 |
| `MAX_RETRIES` | `60` | 单个请求上游尝试上限；`0` = 无限重试 |
| `RETRY_INTERVAL` / `RETRY_INTERVAL_429` | `1.0` / `5.0` | 普通与 429 重试基础间隔（秒） |
| `RETRY_BROAD` | `off` | 是否将 401/403 与网络异常也纳入重试/换 Key |
| `KEY_POOL_FILE` | 空 | CSV 号池文件路径，优先于 `KEY_POOLS` |
| `ADMIN_PASSWORD` | 空 | 管理面板（`/stats`、`/logs`、`/key-pools`、`/settings`）密码 |
| `SETTINGS_PAGE_ENABLED` | `false` | 是否启用网页配置中心 `/settings` |
| `SSE2WS_MODE` | `off` | 设为 `bridge` 开启 Codex Responses WS 桥接 |

完整配置表见 [完整配置项](docs/configuration.md)。

## 健康检查与文档

```bash
curl http://127.0.0.1:8080/health
```

- [完整配置项](docs/configuration.md)
- [多上游路由](docs/routing.md)
- [号池与在线同步](docs/key-pool.md)
- [重试与竞速模式](docs/retry.md)
- [日志、DLP 与记录格式](docs/logging-and-dlp.md)
- [健康检查与可视化面板](docs/dashboard.md)

## 致谢与免责声明

- 基于 [FastAPI](https://fastapi.tiangolo.com/)、[uvicorn](https://www.uvicorn.org/)、[httpx](https://www.python-httpx.org/)、[ECharts](https://echarts.apache.org/) 构建。
- 本项目仅供个人学习与技术研究使用，按 [MIT](LICENSE) 协议开源；使用者需自行遵守上游服务条款与当地法律法规，不得用于绕过限流、计费或访问控制。
