# 日志、DLP 与记录格式

[返回 README](../README.md)

## 重试日志与分片统计

每次请求完成后向 `LOG_DIR`（默认 `logs/`）追加一行 JSONL：

```text
logs/
  retry_2026-07-07.jsonl          # 按天与 32 MiB 自动分片（超限切 _000001.jsonl）
  retry_2026-07-07.jsonl.stats.json
  _summary.json                   # 全局累计汇总，不随明细清理丢失
  _stats.sqlite3                  # 统计面板时间线与分位数索引
```

- **清理与迁移**：启动时自动清理超过 `LOG_RETENTION_DAYS` 天的明细（`0` = 不清理），`_summary.json` 永久保留；首次启动若存在旧版单文件 `retry_log.jsonl`，自动拆分迁移。
- **客户端 IP**：依次识别 `CF-Connecting-IP`、`X-Forwarded-For`、`X-Real-IP`，且不会透传给模型上游。
- **大日志保护**：统计与诊断读取在后台线程串行执行并受内存/扫描上限保护，超限时通过 `analysis_truncated` / `truncated` 提示。Docker 标准输出日志按 `10 MiB × 3` 轮转，不影响 JSONL 明细。

## DLP 敏感信息防护

在 `.env` 中开启脱敏或拦截：

```env
DLP_MODE=redact   # off=关闭 | audit=仅告警 | redact=脱敏后转发 | block=返回422拦截
DLP_RULES=private_key,ai_tokens,code_tokens,cloud_tokens,saas_tokens,package_tokens,credentials,csv_credentials,jwt,connection_string,id_card,bank_card,structured_secret
DLP_MAX_BODY_BYTES=16777216
```

- **扫描范围**：对 Chat/Responses/Anthropic 请求扫描所有用户消息与工具输出（跳过 `id`/`type` 等结构字段与 system/assistant 内容）；其它 JSON 回退全字段扫描。启用号池时同步精确匹配内存中的已知 Key（`known_secret`）。
- **编码与压缩**：支持受限解压 `gzip`/`deflate` 后明文扫描；默认递归解码 `DLP_DECODE_DEPTH=2` 层 Base64/Base64URL/hex/percent 编码。
- **自定义规则**：维护在 `retry_proxy/dlp_rules.yaml`（可通过 `DLP_RULE_FILE` 指定），修改后可先校验：
  ```bash
  python -m retry_proxy.dlp validate
  ```
- **主动豁免**：仅在可信个人部署设 `DLP_ALLOW_EXEMPTIONS=true` 时，用 `[[ALLOW_SENSITIVE]]...[[/ALLOW_SENSITIVE]]` 包裹需放行内容（转发前移除标记）。

## JSONL 字段说明

| 字段 | 说明 |
|---|---|
| `ts` / `method` / `path` / `provider` | 结束时间、方法、路径与供应商 |
| `model` / `upstream_model` | 请求模型名 / 上游响应自报的实际模型名（可选） |
| `upstream_status` / `final_status` | 末次上游状态码 / 返回客户端状态码 |
| `attempts` / `retries` / `duration_s` | 尝试次数、重试次数与总耗时（秒） |
| `succeeded` / `stream_status` / `stream_error_status` | 是否完整成功、流结束状态与流内识别到的错误码 |
| `prompt_tokens` / `completion_tokens` / `total_tokens` / `cached_tokens` | Token 用量与缓存读取明细 |
| `retry_codes` | 重试遇到的状态码列表，如 `[503, 429]` |
| `key_pool` / `key_id` / `key_attempts` | 号池标识、最终 Key 与逐次尝试判定 |

常用命令行分析：

```bash
# 统计当天各模型重试次数
jq -s 'group_by(.model) | map({model:.[0].model, n:length, avg_retries:(map(.retries)|add/length)})' logs/retry_$(date +%Y-%m-%d).jsonl

# 对比请求模型与上游实际模型
jq -r 'select(.upstream_model) | "\(.model) -> \(.upstream_model)"' logs/retry_$(date +%Y-%m-%d).jsonl | sort | uniq -c
```
