# 健康检查与可视化面板

[返回 README](../README.md)

## 健康检查

```bash
curl http://127.0.0.1:8080/health
```

无需鉴权，返回最小探活状态、`routes`（已配置路由）和 `key_pools`（各 Key 冷却/失败状态）。

## 管理面板（需 `ADMIN_PASSWORD`）

首次访问跳转到登录页（Cookie 有效期 30 天，HTTPS 部署建议设 `ADMIN_COOKIE_SECURE=true`），API 客户端可直接用 `Authorization: Bearer $ADMIN_PASSWORD` 调用 `/stats/api` 等接口。

| 路径 | 功能 | 说明 |
|---|---|---|
| `/stats` | 统计分析 | 支持今天 / 7天 / 30天 / 全部；含 `_summary.json` 累计总览、号池健康度、状态码/重试/耗时分位数与 Token 缓存统计 |
| `/logs` | 实时日志 | 查看/筛选进程内存中的实时日志（虚拟列表渲染，重启清空；工具栏“清空”仅清当前视图） |
| `/requests` | 请求排查 | 设 `REQUEST_BODY_LOGGING=true` 后启用；查看最近 500 条请求的脱敏 JSON 正文（二进制字段显示 `[omitted]`） |
| `/key-pools` | 号池管理 | 配置在线同步来源、调度策略、手动 Key 与可用性检测 |
| `/settings` | 配置中心 | 设 `SETTINGS_PAGE_ENABLED=true` 后启用；网页查看与热更新/持久化 `.env` 配置 |

> **可用率口径**：**上游可用率** = 首次尝试即成功占比（`retries==0 && final_status<400`）；**下游可用率** = 重试后最终成功占比（`final_status<400`）。两者差值为重试挽救的请求数。

## 统一外观

五个管理页共用 `/admin/assets/` 下的 `admin_theme.css` 与 `admin_ui.js`（需登录后访问）：

- **主题**：右上角菜单切换跟随系统 / 浅色 / 深色（存 `localStorage` `lrp.theme`，首屏无闪白）。
- **密度**：舒适 / 紧凑（`lrp.density`），仅压缩留白与行高。
- **部署注意**：源码运行修改即生效；Docker 部署需重建镜像。
