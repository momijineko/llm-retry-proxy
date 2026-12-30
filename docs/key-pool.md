# 号池（Key Pool）

[返回 README](../README.md)

配置 `KEY_POOL_FILE` 或 `KEY_POOLS` 后，代理会自动注入上游鉴权头并按倍率从低到高降级切换 Key；未配置时保持纯透传。

## 配置格式

### 1. CSV 文件（推荐，优先级高于环境变量）

```env
KEY_POOL_FILE=key_pool.csv
```

项目附带 `key_pool.csv.example`，复制为 `key_pool.csv` 即可使用（进程启动时读取，修改需重启；在线同步号池支持热更新）：

```csv
key,url,provider,label,sort,models,paths,auth_header,auth_scheme
sk-cheap-group,,,低倍率组,0.02,,,,
sk-image,https://aihub.top,aihub,生图组,1,gpt-image-*;imagen-*,images/*;v1/images/*,,
```

| 字段 | 说明 |
|---|---|
| `key` | 必填，上游 API Key |
| `url` | 上游地址（留空取 `UPSTREAM_URL`）；同一规范化 URL 必须共用同一个 `provider` |
| `provider` | 供应商标签（留空取 `PROVIDER`） |
| `label` | 展示标签（留空取 Key 前 8 位），日志中显示为 `label\|sort` |
| `sort` | 倍率/排序值，数值越小越优先；未配置时排在末尾 |
| `models` / `paths` | 分号分隔的 glob 规则；命中专用行时仅在专用行内选 Key，未命中时仅用普通行 |
| `auth_header` / `auth_scheme` | 单行覆盖全局 `KEY_AUTH_HEADER` / `KEY_AUTH_SCHEME`（填 `-` 或 `none` 表示裸 Key） |

### 2. 环境变量（适合少量 Key）

```env
KEY_POOLS=sk-cheap;sk-normal;sk-premium
# 多上游格式：url|provider|key1;key2，逗号分隔
KEY_POOLS=https://aihub.top|aihub|sk-cheap;sk-premium,https://other.com|other|sk-other1;sk-other2
```

### 3. 自定义全局鉴权头

```env
KEY_AUTH_HEADER=x-api-key
KEY_AUTH_SCHEME=           # 留空直接发送裸 Key
```

## 降级、熔断与粘性

- **鉴权分流**：配置 `PROXY_API_KEY` 后，携带该 Key 的请求走号池（`Authorization: Bearer` 或 Anthropic 客户端常用的 `x-api-key`，代理会剥离后注入上游 Key）；未携带或不匹配的请求保持原样透传；目标上游无号池时返回 503。
- **串行降级**：号池固定串行调度（不受 `HEDGE_MODE` 影响），失败后按同倍率或更高倍率立即切换下一个 Key，不回头扫更低倍率；全部候选冷却时才进入退避等待。
- **分状态指数熔断**：默认 5xx 冷却 30s、429 冷却 60s、401/403 冷却 30 分钟；主机连接失败不熔断单 Key。同类错误连续发生时冷却翻倍（上限 `KEY_COOLDOWN_MAX`，默认 1 小时），任意成功响应清零；429 带 `Retry-After` 时取更大值（受 `RETRY_AFTER_MAX` 封顶）。
- **先策略、后粘性**（`KEY_STICKY` 默认 120s，`0` 禁用）：先由调度策略选出候选集，再在候选集内复用粘性 Key。全部 Key 熔断时等待最早到期 Key（超时 `KEY_POOL_WAIT_TIMEOUT` 默认 120s 返回 503）。
- **日志统计**：记录 `key_pool`、`key_id` 和 `key_attempts`，在统计面板按号池单独展示可用率；重复标签自动追加短指纹。

---

## 在线同步（`/key-pools`）

配置 `ADMIN_PASSWORD` 后访问 `/key-pools` 管理在线来源与手动 Key。

> **单进程限制**：在线同步与熔断状态保存在内存，生产部署仅支持单 Uvicorn worker、单容器副本；状态写入 `KEY_POOL_SYNC_STATE_FILE`（默认 `logs/.key_pool_sync.json`，权限 `0600`），配置 `KEY_POOL_SYNC_SECRET` 或 `ADMIN_PASSWORD` 后密文落盘。

- **SSRF 防护**：默认拒绝私有、回环、链路本地及云元数据地址；自建局域网上游需设 `KEY_POOL_ALLOW_PRIVATE_BASE_URL=true`。
- **路由优先级**：同前缀、同 `provider` 的在线来源在运行时优先于静态池与 `EXTRA_UPSTREAMS` 测试路由；删除来源后恢复原配置。
- **手动添加 Key**：支持按 `key|标签|倍率` 批量添加并立即生效，不参与后台同步。

### 适配器说明

| 适配器 | 适用站点 | 说明 |
|---|---|---|
| `sub2api` | Sub2API | 邮箱密码登录（仅存刷新令牌），同步完整 Key、分组、默认/专属倍率与模型能力 |
| `aihub` | AIHub (`aihub.top`) | `sub2api` 专用分支，结合供应商大厅 `/api/v2/public/providers` 筛选、屏蔽降智模型与按真实成本排序 |
| `newapi` | New API | 用户名/邮箱登录，同步启用 Token、倍率与模型限制；支持按 UTF-8 50 字节截断建 Token 与 Cookie 会话回退 |

#### AIHub 适配器专项规则

- **参与判定**：仅允许 `visible_in_hall != false`、`model_detection.status == "passed"` 且大厅角标未标记降级的分组参与目录、建 Key 与路由；`available` 探针瞬时状态不参与判定。不通过分组立即退出路由，遗留 Key 需**连续两轮**判定不通过才删除。
  - **大厅角标（降级/通过）**：读取大厅 `badges` / `reputation`，并补充 `/api/v2/public/providers/media` 的卡片角标（分组 ID 分批请求），命中 `degraded`、`downgrade`、`降级`、`降智` 等标记的分组按“降级”处理（等同于检测未通过，不进入目录、自动建 Key 与路由）。角标接口失败时沿用上次结果，避免分组抖动；角标分布会写入同步状态并在管理页展示“大厅降级排除”计数。
- **精细屏蔽**：`model_detection.stages` 中 `text` / `image` 失败仅移除对应端点族；`model_cards[].health == "failed"` 的模型写入 `rejected_models`（仅避开该模型）。
- **专用图片分组（「图片分组」页签）**：`supplier_image=true` 或 `model_cards` 全为生图模型的分组识别为图片分组。
  - **参与规则**：豁免 `model_detection.status == "passed"` 判定（纯图片组通常无 `model_detection`，`Image2原生` 可能为 `detection_failed`），仍要求大厅可见、active 且无降级角标；不进入目录/建 Key/路由的限制不再误伤它们。
  - **能力隔离**：只开放 `images` 端点族、`image_generation=true` 并标记 `image_group`；模型列表只保留图片模型，运行时拒绝文本模型与文本端点请求，也不会因 `image` 探测阶段失败被关掉生图。
  - **自动建 Key 与改绑**：作为独立的 `image` 逻辑平台优先整体纳入 `AIHUB_MAX_KEYS` 上限，可生图分组全部自动建 Key 或由多余 Key 改绑覆盖，不按比例配额挤掉；仅图片分组自身数量超过上限时才按单价与模型覆盖筛选（优先覆盖已有缓存/大厅中的图片模型种类，避免独有型号因单价略高被挤出）。其余平台再在剩余名额内做保底 + 比例配额，互不挤占文本分组名额。失效/熔断的图片 Key 优先改绑到未覆盖图片分组。
  - **便宜优先**：建 Key 排序按 `image_price_1k`（缺失时回退名义倍率）从低到高，不使用缓存折算倍率。运行 `/v1/images/*` 请求会从请求体 `size` 解析尺寸档位（`1024x1024`/`1536x1024` 算 1K，`2048x2048`/`2560x1440` 或最长边 ≤ 2560 算 2K，`4096x4096`/`3840x2160` 等算 4K，也支持 `1k`/`2k`/`4k` 字面量；未传或 `auto` 按 1K），按对应档位单价（1K/2K/4K 缺报价的分组回退名义倍率）从低到高选路；不同尺寸使用独立视图，候选全是专用图片分组时固定 `cost` 策略，不受文本缓存/TTFT 策略影响。
- **有效倍率排序**：优先采用大厅 `effective_multiplier`（缺失时按 `名义倍率 × (1 - 0.9·CH) / (1 - 0.9·参考CH)` 本地计算）。
- **自动补齐、200 上限与改绑轮换**：开启「同步时自动补齐 Key」后，受 `AIHUB_MAX_KEYS`（默认 `200`）约束：
  - **多平台保底 + 比例配额**：`passed` 分组总数超过上限时，按平台保底 `5` 个名额（不足按实际数量）+ 剩余名额按比例分配，避免单一低价平台占满槽位。
  - **优先改绑复用（`PUT /api/v1/keys/{id}/group`）**：失效 Key、同组重复 Key、本地连续失败熔断 Key（优先同平台替补，旧分组冷却 30 分钟防震荡）以及超出配额的尾部 Key，优先直接改绑到更优的未覆盖分组，再删除多余失效 Key。
  - **新建与限流**：未满上限时在剩余配额内每轮最多建 20 个；命中 429/账号限流立即停手并冷却 30 分钟（单分组失败同样冷却 30 分钟）。

### 运行时调度策略与能力隔离

每个在线来源可在管理页选择以下策略（静态 CSV 固定为最低倍率优先）：

- **最低倍率优先**：按有效倍率从低到高选择。
- **首 Token 优先**：按“端点类型 + 模型 + 分组”统计真实 TTFT EWMA（样本 5 分钟过期），可叠加外部数据源作冷启动先验。
- **缓存命中优先**：按 Responses 响应累计 `cached_tokens / input_tokens`，连续低于下限（`KEY_CACHE_HIT_CONFIRMATIONS`）才切组。
- **兼顾三者**：倍率决定成本层，TTFT 滞回（`KEY_TTFT_HYSTERESIS`）控制升级，同成本带（`KEY_CACHE_TIER_TOLERANCE`）内优选缓存达标分组，并按 `KEY_TTFT_RETEST_INTERVAL` 借单个请求复测低倍率组。
- **Codex 会话粘性与无缓存熔断**：可按 `thread_id` / `session_id` / `prompt_cache_key` 保持会话分组；连续 `KEY_CACHE_MISS_THRESHOLD`（默认 3）次长输入（≥ 1024 token）无缓存时熔断该分组 1 小时。
- **自动能力硬约束**：根据 `platform`、生图权限与 `/v1/models` 生成端点族和模型约束（手工 `models`/`paths` 只能进一步收窄）；真实请求返回明确模型拒绝错误时自动记录并切组，无兼容路由时返回 403 `key_pool_no_compatible_route`。
- **Responses → Messages 协议兼容**：只有 `messages` 端点族的 Claude 分组会在客户端请求 `/v1/responses` 时自动做协议翻译（HTTP 与 WebSocket 桥接两条路径一致）（改写请求体与转发地址、把上游 JSON/SSE 翻译回 Responses 形状），仍按原有倍率/TTFT 策略选路；`previous_response_id`、`text.format` 结构化输出和 Responses 内置工具（`web_search` 等）无法翻译，这类请求保持 403。自定义（freeform）工具会临时展开成单 `input` 字符串参数的函数，响应方向还原成 `custom_tool_call`。

### 写操作限流、外部数据源与可用性检测

- **写操作限流**：建 Key（`KEY_POOL_CREATE_DELAY=1.5s`）、删 Key（`KEY_POOL_DELETE_DELAY=1.0s`）遇 429 指数退避并立即停止本轮。
- **外部数据源**：可为在线号池绑定公网 HTTP(S) JSON 接口（支持点路径映射、`pass_ratio` 通过率判断、New API 同源会话复用）用于补充 TTFT 先验或健康度过滤；AIHub 适配器已内置大厅逻辑，无需重复配置。
- **手动检测**：「检测可用性」与「检测可用模型」仅在手动点击时低并发探测，真实拒绝错误按端点族隔离。

### 常用同步环境变量

```env
KEY_POOL_SYNC_DEFAULT_ADAPTER=sub2api
KEY_POOL_SYNC_URL=https://aihub.top
KEY_POOL_SYNC_INTERVAL=300
KEY_POOL_EXPERIENCE_TIMEOUT=60
KEY_POOL_CREATE_DELAY=1.5
KEY_POOL_DELETE_DELAY=1.0
AIHUB_MAX_KEYS=200
```
