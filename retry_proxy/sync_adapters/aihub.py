"""AIHub（aihub.top）二次开发版 Sub2API 适配器。

AIHub 的供应商大厅由 ``/api/v2/public/providers`` 提供分组可售状态、
模型检测结果、按模型的降智健康度以及真实的缓存/成本指标；而
``/api/v1/groups/available`` 只返回站点内全部 active 分组。大厅接口现已要求
登录态（匿名请求返回 ``401 HALL_AUTH_REQUIRED``，旧路径
``/api/v1/public/providers`` 固定返回 410），因此适配器复用号池自身的
access token 调用它，401 时刷新一次令牌后重试。本适配器在 Sub2API 的标准
流程之外多做一层判断：

1. **分组筛选**：只有大厅快照中可见、且模型检测状态为 ``passed`` 的分组才参与
   号池；``suspected``、``not_tested``、检测失败以及大厅未收录（已下线、改为
   私有）的分组都不参与选择分组、自动建 Key 和路由，其遗留 Key 会在连续两轮
   判定后删除。``available`` 是 AIHub 自己探针的瞬时结果（实测 20~40 秒内
   272 个分组中有 12 个翻转），只作为展示参考，绝不参与判定。
2. **按能力屏蔽**：``model_detection.stages`` 区分 text / image / detection 三层，
   text 失败只排除文本端点、image 失败只排除生图，其余能力继续可用。
3. **按模型降智屏蔽**：``model_cards[].health`` 给出分组内单个模型的健康度，
   failed 的模型会写入 ``rejected_models``，只避开该模型而非整组。
4. **专用图片分组**：``supplier_image`` 或模型卡片全为图片模型的分组不参与
   ``passed``/``detection_failed`` 检测判定（图片分组按张计价、基本没有文本模型
   降智问题），只要求大厅可见且未标记降级。图片分组只开放 ``images`` 端点、
   在配额分配中作为独立的 ``image`` 平台优先全部纳入上限并参与改绑，运行时按
   图片单价（``image_price_1k``，缺失时用倍率）最低优先选路。
5. **有效成本**：``effective_multiplier`` 是把缓存命中折进后的真实倍率
   （实测公式 ``rate × (1-0.9·CH)/(1-0.9·参考CH)``），作为分组排序依据，
   使“最低成本优先”不再被名义倍率误导。

大厅数据量较大（单条目约 22KB、整体近 6MB），因此状态文件中只保存归一化后的
精简快照，不保存原始条目。
"""

import collections
import os
import time
import uuid

from ..config import logger, settings
from ..model_capabilities import is_image_model_name
from .base import (PoolSyncError, WriteThrottle, is_rate_limited,
                   request_with_retry, write_delay)
from .sub2api import Sub2APIAdapter, _models_allowed_by_limits, _number_text, _unwrap

# 大厅 ``model_detection.status`` 中唯一允许参与号池的状态。大厅页面的
# “检测通过”筛选也是这个状态；其余状态（``suspected``、``not_tested``、
# ``detection_failed`` 等）与缺失状态都不参与目录、建 Key 与路由。
PARTICIPATION_DETECTION_STATUSES = frozenset({"passed"})

# 大厅卡片角标中表示“降级/降智”的标记。页面的“降级/通过”筛选就是这层含义：
# 命中任一项的分组不会参与选路、自动建 Key，也不会被选为候选。
DEGRADED_BADGE_MARKERS = (
    "degraded", "degrade", "downgrade", "downgraded", "降级", "降智",
)
# 角标归一化时忽略的键：时间戳/ID 不参与语义，图片类字段体积大且无分类信息。
_BADGE_IGNORED_KEYS = frozenset({
    "group_id", "id", "generated_at", "expires_at", "updated_at", "created_at",
    "color", "tone", "icon", "image", "image_url", "svg", "background",
})

# 检测阶段 -> 该阶段失败时应排除的端点族。
STAGE_ENDPOINT_FAMILIES = {
    "text": ("chat", "responses", "messages", "gemini"),
    "image": ("images", "gemini_image"),
    "detection": None,  # 基础可用性阶段，失败即整组不可用
}

# 模型健康度中会被排除该模型的状态。``insufficient`` 只代表样本不足，
# 不作为降智证据，仍保留可用。
MODEL_UNHEALTHY_STATUSES = frozenset({"failed"})

# 有效倍率公式中的缓存读折扣与参考命中率。AIHub 用 0.9（缓存读为输入价的
# 10%）把缓存收益折算进倍率。参考命中率由平台按全局统计滚动更新（实测从
# 0.7469506 漂移到 0.7542126），因此优先使用大厅每轮返回的
# ``range_cache.reference_cache_hit_rate``；下面的常量仅在缺少该字段时兜底。
DEFAULT_CACHE_DISCOUNT = 0.9
DEFAULT_REFERENCE_CACHE_HIT_RATE = 0.7542126

PROVIDERS_PATH = "/api/v2/public/providers"
# 大厅卡片角标（页面的“降级/通过”筛选）来自独立的媒体接口，单个分组请求只
# 返回角标元数据；按分组 ID 分批拉取，失败时沿用上次快照。
MEDIA_PATH = "/api/v2/public/providers/media"
MEDIA_BATCH = 100
# 旧版大厅接口已被上游下线（固定返回 410 “Provider Hall V1 has been
# retired”），只在新路径确认不存在时探测一次，避免把 410 当成真实错误。
PROVIDERS_LEGACY_PATH = "/api/v1/public/providers"
# 仅这些状态码说明“路径不存在”，值得回退到旧路径；401/410 等是明确答复。
PROVIDERS_PATH_MISSING_STATUSES = frozenset({404, 405})

# 同步时自动建 Key 的每轮上限。一次同步会持有号池锁，无上限地补齐 272 个
# 分组会让一次同步持续十几分钟；按有效倍率从低到高每轮补这么多，剩余留待
# 下轮同步。
AUTO_CREATE_MAX_PER_ROUND = 20
# 建 Key 失败的分组在此时长内不再重试，避免每轮同步都撞同一个不可建 Key
# 的分组（额度用尽、分组已关闭等）而白白消耗限流额度。
AUTO_CREATE_RETRY_COOLDOWN = 1800.0
# 上游对建 Key 的频率限制是按账号计的（错误文本 “too many api keys created
# recently”），命中后整轮自动补齐暂停这么久，否则每次同步都会白撞一次。
AUTO_CREATE_RATE_LIMIT_COOLDOWN = 1800.0
# AIHub 单账号默认最大 Key 上限。
DEFAULT_MAX_KEYS = 200
# 单轮同步最多执行改绑分组的 Key 数量，避免打满写接口。
REBIND_MAX_PER_ROUND = 20
# 本地运行时连续失败且处于冷却中的 Key 达到该次数后，同步期允许将其改绑到
# 其他尚未覆盖的检测通过分组。
REBIND_UNHEALTHY_FAILURES = 3
# 因运行时连续失败而被换掉的分组在此时长内不再被立即选回，防止乒乓震荡。
REBIND_UNHEALTHY_COOLDOWN = 1800.0
# 超过单账号 Key 上限时，每个有通过分组的平台至少保底保留的 Key 数量。
PLATFORM_QUOTA_FLOOR = 5
# 图片分组在配额/改绑中使用的独立逻辑平台名，避免与 openai 文本分组互相挤占。
IMAGE_GROUP_PLATFORM = "image"
_KEY_LIMIT_ERROR_HINTS = (
    "limit", "maximum", "exceeded", "max keys", "上限", "最多", "超过",
)


def _is_key_limit_error(exc):
    text = str(exc or "").lower()
    if is_rate_limited(exc):
        return False
    return any(hint in text for hint in _KEY_LIMIT_ERROR_HINTS)


def _bool_value(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on", "available", "enabled", "active"):
        return True
    if text in ("0", "false", "no", "off", "unavailable", "disabled", "inactive"):
        return False
    return None


def _ratio(value):
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if 0 <= value <= 1 else None


def _multiplier(value):
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _auto_create_rank(entry):
    """自动建 Key 的排序权重：有效倍率（图片分组为单价）越低越先建。"""
    entry = entry or {}
    value = None
    if entry.get("image_only"):
        value = _multiplier(entry.get("image_price"))
    if value is None:
        value = _multiplier(entry.get("effective_multiplier"))
    return float("inf") if value is None else value


def _image_model_patterns(models, entry):
    """图片分组的模型范围只保留生图模型，缺失时回退大厅卡片模型列表。"""
    filtered = sorted({str(m).strip().lower() for m in (models or ())
                      if is_image_model_name(str(m))})
    if filtered:
        return filtered
    fallback = sorted({str(m).strip().lower() for m in (entry.get("image_models") or ())
                      if is_image_model_name(str(m))})
    return fallback or ["gpt-image-*"]


def effective_multiplier(rate, cache_hit_rate,
                         reference=DEFAULT_REFERENCE_CACHE_HIT_RATE,
                         discount=DEFAULT_CACHE_DISCOUNT):
    """把缓存命中折算进名义倍率，得到真实成本排序依据。

    与 AIHub 大厅的 ``effective_multiplier`` 等价：
    ``rate × (1 - discount·CH) / (1 - discount·参考CH)``。命中率高于参考值
    时打折，低于参考值时加价。
    """
    rate = _multiplier(rate)
    if rate is None:
        return None
    denominator = 1 - discount * reference
    if denominator <= 0:
        return rate
    cache_hit_rate = _ratio(cache_hit_rate)
    if cache_hit_rate is None:
        # 没有实测命中率时按参考值处理，等价于不调整。
        cache_hit_rate = reference
    return rate * (1 - discount * cache_hit_rate) / denominator


def badge_labels(value):
    """把大厅角标归一化成小写标签列表。

    大厅的 ``badges`` / ``reputation`` 字段在不同上版本里有字符串、对象与
    布尔标记几种形态（例如 ``"degraded"``、``{"code": "degraded",
    "label": "降级"}``、``{"degraded": true}``），这里统一拆成标签串，
    供 :func:`degraded_badge` 做降级判定与界面展示。
    """
    labels = []

    def add(text):
        if len(labels) >= 8:
            return
        raw = str(text or "").strip()
        if not raw:
            return
        leaf = raw.rsplit("/", 1)[-1].split("?", 1)[0].strip().lower()
        if leaf and leaf not in labels:
            labels.append(leaf[:40])

    def walk(node, depth):
        if depth > 4 or len(labels) >= 8:
            return
        if isinstance(node, str):
            add(node)
        elif isinstance(node, dict):
            for key, item in node.items():
                name = str(key).strip().lower()
                if name in _BADGE_IGNORED_KEYS:
                    continue
                if isinstance(item, bool):
                    if item:
                        add(name)
                    continue
                walk(item, depth + 1)
        elif isinstance(node, list):
            for item in node:
                walk(item, depth + 1)

    walk(value, 0)
    return labels


def degraded_badge(entry):
    """返回导致排除的降级角标；没有降级标记时返回空串。"""
    if not entry:
        return ""
    for label in list(entry.get("badges") or ()) + list(entry.get("reputation") or ()):
        lowered = str(label).lower()
        if any(marker in lowered for marker in DEGRADED_BADGE_MARKERS):
            return str(label)
    return ""


def hall_entry(item):
    """把大厅条目归一化为本适配器使用的精简结构。

    只保留筛选、排序与展示需要的字段；原始条目接近 22KB，不进入状态文件。
    """
    if not isinstance(item, dict):
        return {}
    detection = item.get("model_detection")
    detection = detection if isinstance(detection, dict) else {}
    stages = detection.get("stages")
    stages = stages if isinstance(stages, dict) else {}
    stage_states = {}
    for name in STAGE_ENDPOINT_FAMILIES:
        stage = stages.get(name)
        if isinstance(stage, dict):
            stage_states[name] = str(
                stage.get("published_state") or stage.get("state") or ""
            ).strip().lower()

    unhealthy_models = []
    model_health = {}
    card_models = set()
    for card in item.get("model_cards") or []:
        if not isinstance(card, dict):
            continue
        model = str(card.get("model") or "").strip().lower()
        health = str(card.get("health") or "").strip().lower()
        if model:
            card_models.add(model)
        if not model or not health:
            continue
        model_health[model] = health
        if health in MODEL_UNHEALTHY_STATUSES:
            unhealthy_models.append(model)

    supplier_image = bool(item.get("supplier_image"))
    # 专用图片分组（supplier_image）或卡片模型全部是图片模型的分组，如
    # 「图片分组」页签下按张计费的 Plus/Pro 组与 Image2原生。
    image_only = bool(
        supplier_image
        or (card_models and all(is_image_model_name(m) for m in card_models))
    )
    image_models = sorted(
        m for m in (card_models or model_health.keys()) if is_image_model_name(m)
    )
    image_price = _multiplier(item.get("image_price_1k"))
    image_price_2k = _multiplier(item.get("image_price_2k"))
    image_price_4k = _multiplier(item.get("image_price_4k"))

    range_cache = item.get("range_cache")
    range_cache = range_cache if isinstance(range_cache, dict) else {}
    cache_hit_rate = _ratio(range_cache.get("weighted_cache_hit_rate"))
    if cache_hit_rate is None:
        # 部分条目把命中率放在字符串字段里，例如 "56.40%"。
        raw = str(item.get("cache_hit_rate") or "").strip().rstrip("%")
        try:
            cache_hit_rate = _ratio(float(raw) / 100) if raw else None
        except (TypeError, ValueError):
            cache_hit_rate = None
    rate = _multiplier(item.get("rate_multiplier"))
    published_effective = _multiplier(item.get("effective_multiplier"))
    reference = _ratio(range_cache.get("reference_cache_hit_rate"))
    return {
        "group_id": item.get("group_id", item.get("id")),
        "code": str(item.get("code") or item.get("name") or ""),
        "platform": str(item.get("platform") or "").strip().lower(),
        "available": _bool_value(item.get("available")),
        "visible_in_hall": _bool_value(item.get("visible_in_hall")),
        "detection_status": str(detection.get("status") or "").strip().lower(),
        "detection_stages": stage_states,
        "supplier_image": supplier_image,
        "image_only": image_only,
        "image_models": image_models if image_only else [],
        "image_price": image_price if image_only else None,
        "image_price_2k": image_price_2k if image_only else None,
        "image_price_4k": image_price_4k if image_only else None,
        "badges": badge_labels(item.get("badges")),
        "reputation": badge_labels(item.get("reputation")),
        "unhealthy_models": sorted(set(unhealthy_models)),
        "model_health": model_health,
        "cache_hit_rate": cache_hit_rate,
        "cache_reference": reference,
        "cache_ready": bool(range_cache.get("ready")),
        "rate_multiplier": rate,
        "effective_multiplier": (
            published_effective if published_effective is not None
            else effective_multiplier(rate, cache_hit_rate, reference or
                                      DEFAULT_REFERENCE_CACHE_HIT_RATE)
        ),
        "success_rate": _ratio((item.get("success_rates") or {}).get("1h")),
        "sla": _ratio(item.get("sla")),
        "ttft_ms": _multiplier(
            (item.get("avg_ttft_ms"))
            or ((item.get("range_cache") or {}).get("avg_ttft_ms"))
        ),
        "long_context_pricing": bool(item.get("long_context_pricing_enabled")),
        "input_multiplier": _multiplier((item.get("input_comparison") or {}).get("multiplier")),
    }


def participation_reason(entry):
    """返回分组不参与号池的原因；参与时返回空字符串。

    ``entry`` 为空表示大厅快照中没有该分组（已下线、转为私有或 ID 变更）。
    普通分组只允许大厅可见且模型检测 `passed` 的分组，“疑似”“未检测”与检测失败都
    不参与；专用图片分组（``image_only``）豁免检测状态与降级角标以外的限制。
    ``available`` 仍是探针瞬时状态，不参与判定，否则会把整个号池反复删空。
    """
    if not entry:
        return "供应商大厅未收录"
    if entry.get("visible_in_hall") is False:
        return "大厅已下架"
    badge = degraded_badge(entry)
    if badge:
        # 页面角标降级（例如“降级”筛选）意味着分组整体降智，不再参与选路与建 Key。
        return f"大厅标记降级({badge})"
    if entry.get("image_only"):
        # 图片分组按张计价，大厅的 model_detection 面向文本/综合模型（纯图片组
        # 常为 null，个别如 Image2原生 为 detection_failed），不参与判定。
        return ""
    status = str(entry.get("detection_status") or "").strip().lower()
    if status not in PARTICIPATION_DETECTION_STATUSES:
        return f"模型检测未通过({status or '未检测'})"
    return ""


def stage_disabled_families(entry):
    """返回因检测阶段失败而应屏蔽的端点族集合。"""
    disabled = set()
    stages = entry.get("detection_stages") or {}
    for stage, families in STAGE_ENDPOINT_FAMILIES.items():
        if not families:
            continue
        if stages.get(stage) in ("failed", "error"):
            disabled.update(families)
    return disabled


def _hall_error_message(response):
    """把大厅接口的错误响应翻译成可执行的提示。

    上游对匿名请求返回 ``401 HALL_AUTH_REQUIRED``、对失效令牌返回
    ``401 INVALID_TOKEN``，两者处理方式不同（重新连接 / 重新登录），不能都
    折叠成一句 “HTTP 401”。
    """
    status = response.status_code
    try:
        payload = response.json()
    except (ValueError, TypeError):
        payload = None
    code = message = ""
    if isinstance(payload, dict):
        code = str(payload.get("code") or "").strip()
        message = str(payload.get("message") or "").strip()
    # 部分错误把状态码本身放在 ``code`` 里（如 ``{"code": 410}``），不要重复。
    suffix = f" {code}" if code and code != str(status) else ""
    if status == 401:
        if code == "HALL_AUTH_REQUIRED":
            hint = "大厅接口要求登录态或只读 Hall API Key，请断开后重新连接"
        elif code == "INVALID_TOKEN":
            hint = "登录令牌已失效，请断开后重新连接"
        else:
            hint = "大厅接口拒绝了当前凭据，请断开后重新连接"
        return f"{hint} (HTTP 401{suffix})"
    if status == 410:
        return f"大厅接口已下线 (HTTP 410{suffix})"
    detail = f"HTTP {status}{suffix}"
    if message:
        detail += f": {message}"
    return f"供应商大厅接口请求失败 ({detail})"


def _hall_items(payload):
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        items = payload.get("items")
        if items is None:
            nested = payload.get("data")
            items = nested.get("items") if isinstance(nested, dict) else nested
    else:
        items = None
    if not isinstance(items, list):
        raise PoolSyncError("AIHub 供应商大厅响应格式无法识别")
    return items


def media_labels_by_group(payload):
    """把大厅角标接口的返回归一化成 ``{group_id: [labels]}``。"""
    items = payload
    if isinstance(payload, dict):
        for key in ("items", "groups", "data", "providers", "media"):
            value = payload.get(key)
            if isinstance(value, (list, dict)):
                items = value
                break
    labels = {}
    if isinstance(items, list):
        for item in items:
            if not isinstance(item, dict):
                continue
            group_id = item.get("group_id", item.get("id"))
            if group_id in (None, ""):
                continue
            labels[str(group_id)] = badge_labels(item)
    elif isinstance(items, dict):
        for group_id, value in items.items():
            if str(group_id).strip().isdigit():
                labels[str(group_id)] = badge_labels(value)
    return labels


class AIHubAdapter(Sub2APIAdapter):
    name = "aihub"
    label = "AIHub"
    credential_fields = [
        {"name": "email", "label": "登录邮箱", "type": "email"},
        {"name": "password", "label": "登录密码", "type": "password"},
    ]
    capabilities = ["group_catalog", "create_keys", "delete_keys", "hall_availability",
                    "auto_create_keys"]

    async def _fetch_hall(self, client, source, session, retry=True):
        """读取大厅条目，返回 (session, items)。

        大厅接口现在要求登录态（匿名请求返回 ``401 HALL_AUTH_REQUIRED``），
        因此必须带上本适配器已登录的 access token；401 时刷新一次令牌后重试。
        只有新路径明确不存在（404/405）才探测已下线的旧路径，否则旧路径的
        410 会覆盖掉真正的鉴权错误。
        """
        base_url = source["base_url"].rstrip("/")
        headers = self._headers(session.get("access_token"))
        last_error = None
        for path in (PROVIDERS_PATH, PROVIDERS_LEGACY_PATH):
            try:
                response = await request_with_retry(
                    client, "GET", base_url + path, headers=headers, timeout=30,
                )
            except Exception as exc:
                # 新路径的传输错误不能再回退旧路径：旧路径固定 410，会掩盖真实原因。
                last_error = exc
                break
            if response.status_code == 401 and retry and session.get("refresh_token"):
                session["access_token"] = ""
                session = await self._refresh(client, source, session)
                return await self._fetch_hall(client, source, session, retry=False)
            if response.status_code >= 400:
                last_error = PoolSyncError(_hall_error_message(response))
                if response.status_code not in PROVIDERS_PATH_MISSING_STATUSES:
                    break
                continue
            try:
                return session, _hall_items(_unwrap(response))
            except PoolSyncError as exc:
                # 已拿到 200 但格式不认识，回退已下线的旧路径只会把错误盖成 410。
                last_error = exc
                break
        raise PoolSyncError(f"读取供应商大厅失败: {last_error}")

    async def hall_state(self, client, source, session):
        """读取大厅并按分组 ID 归一化；读取失败时回退到上次成功快照。"""
        # 旧版本曾把原始条目写入状态文件（单轮约 6MB），这里顺带清除遗留字段。
        source.pop("hall_items", None)
        try:
            session, items = await self._fetch_hall(client, source, session)
        except Exception as exc:
            cached = source.get("hall_groups")
            if not isinstance(cached, dict) or not cached:
                raise
            logger.warning(
                f"AIHub 供应商大厅读取失败，继续使用上次快照: "
                f"upstream={source['base_url']} error={exc}"
            )
            return session, cached
        groups = {}
        for item in items:
            entry = hall_entry(item)
            group_id = entry.get("group_id")
            if group_id in (None, ""):
                continue
            groups[str(group_id)] = entry
        previous = source.get("hall_groups")
        previous = previous if isinstance(previous, dict) else {}
        session, media = await self._merge_media(
            client, source, session, groups, previous,
        )
        for group_id, entry in groups.items():
            entry["blocked_reason"] = participation_reason(entry)
        self._log_badge_summary(source, groups)
        source["hall_groups"] = groups
        source["hall_synced_at"] = time.time()
        return session, groups

    async def _merge_media(self, client, source, session, groups, previous):
        """把大厅角标接口的结果合并进快照；失败时沿用上次角标，避免抖动。"""
        error = ""
        media = {}
        if groups:
            try:
                session, media = await self._fetch_media(
                    client, source, session, list(groups),
                )
            except Exception as exc:
                error = str(exc)
        if error != (source.get("hall_media_error") or ""):
            source["hall_media_error"] = error
            if error:
                logger.warning(
                    f"AIHub 大厅角标读取失败，沿用上次结果: "
                    f"upstream={source['base_url']} error={error}"
                )
            else:
                logger.info(
                    f"AIHub 大厅角标接口可用: upstream={source['base_url']}"
                )
        for group_id, entry in groups.items():
            labels = media.get(group_id)
            if labels is None:
                cached = previous.get(group_id) or {}
                labels = list(cached.get("badges") or ())
            # 列表接口偶尔也直接带 badges，两个来源取并集后去重。
            entry["badges"] = list(dict.fromkeys(
                list(entry.get("badges") or ()) + list(labels)
            ))
        return session, media

    async def _fetch_media(self, client, source, session, group_ids):
        """分批读取大厅角标（页面的“降级/通过”筛选数据）。"""
        base_url = source["base_url"].rstrip("/")
        timezone = os.environ.get("TZ") or "Asia/Shanghai"
        labels = {}
        for start in range(0, len(group_ids), MEDIA_BATCH):
            batch = group_ids[start:start + MEDIA_BATCH]
            params = {"group_ids": ",".join(batch), "timezone": timezone}
            session, response = await self._media_request(
                client, source, session, base_url, params,
            )
            if response.status_code >= 400:
                raise PoolSyncError(
                    f"大厅角标接口返回 HTTP {response.status_code}"
                )
            labels.update(media_labels_by_group(_unwrap(response)))
        return session, labels

    async def _media_request(self, client, source, session, base_url, params):
        """请求角标接口；401 时刷新一次令牌后重试。"""
        headers = self._headers(session.get("access_token"))
        response = await request_with_retry(
            client, "GET", base_url + MEDIA_PATH, params=params,
            headers=headers, timeout=30,
        )
        if response.status_code == 401 and session.get("refresh_token"):
            session["access_token"] = ""
            session = await self._refresh(client, source, session)
            headers = self._headers(session.get("access_token"))
            response = await request_with_retry(
                client, "GET", base_url + MEDIA_PATH, params=params,
                headers=headers, timeout=30,
            )
        return session, response

    @staticmethod
    def _log_badge_summary(source, groups):
        """记录大厅角标分布（变化时打一行），供确认“降级/通过”筛选已经生效。"""
        counts = collections.Counter(
            label for entry in groups.values()
            for label in (list(entry.get("badges") or ())
                          + list(entry.get("reputation") or ()))
        )
        summary = dict(counts.most_common(20))
        degraded = sum(
            1 for entry in groups.values() if degraded_badge(entry)
        )
        if (summary == (source.get("hall_badge_summary") or {})
                and degraded == source.get("hall_degraded_count")):
            return
        source["hall_badge_summary"] = summary
        source["hall_degraded_count"] = degraded
        detail = ", ".join(
            f"{label}×{count}" for label, count in summary.items()
        ) or "无"
        logger.info(
            f"AIHub 大厅角标: upstream={source['base_url']} {detail}"
            f" 降级排除={degraded}个"
        )

    # ---------------------------------------------------------------- 同步

    def _filter_state(self, source, hall, group_ids=()):
        """用大厅快照计算本次同步的屏蔽集合。

        除大厅内的分组外，还要覆盖“有 Key 但大厅已不收录”的分组，否则这些
        遗留 Key 会一直留在号池里。
        """
        candidates = set(hall)
        candidates.update(
            str(group_id) for group_id in group_ids if group_id not in (None, "")
        )
        blocked = {}
        for group_id in candidates:
            reason = participation_reason(hall.get(group_id) or {})
            if reason:
                blocked[group_id] = reason
        # 只有本轮与上一轮**连续**判定不可用时才允许删除 Key，避免大厅抖动
        # 造成反复建删，也避免瞬时数据把号池删空。
        previous = source.get("hall_blocked_pending")
        previous = previous if isinstance(previous, dict) else {}
        confirmed = {group_id for group_id in blocked if group_id in previous}
        source["hall_blocked_pending"] = blocked
        return blocked, confirmed

    async def fetch(self, client, source, session):
        session, keys = await self._fetch_all_keys(client, source, session)
        session, groups = await self._get(client, source, session, "/api/v1/groups/available")
        session, rates = await self._get(client, source, session, "/api/v1/groups/rates")
        session, hall = await self.hall_state(client, source, session)
        groups_by_id = {
            str(group.get("id")): group for group in (groups or []) if isinstance(group, dict)
        }
        active_group_ids = {
            key for key, group in groups_by_id.items()
            if group.get("status") in (None, "", "active")
        }
        blocked, confirmed = self._filter_state(
            source, hall,
            tuple(groups_by_id) + tuple(
                str(item.get("group_id")) for item in keys
                if isinstance(item, dict) and item.get("group_id") is not None
            ),
        )
        stale_keys = [
            item for item in keys
            if isinstance(item, dict) and item.get("id") is not None
            and item.get("group_id") is not None
            and (str(item.get("group_id")) not in active_group_ids
                 or str(item.get("group_id")) in confirmed)
        ]
        if source.get("auto_create_keys"):
            session, keys = await self._reconcile_keys_for_passed_groups(
                client, source, session, groups_by_id, active_group_ids,
                keys, stale_keys, hall,
            )
        else:
            session, deleted = await self._delete_keys(client, source, session, stale_keys)
            if deleted:
                logger.info(
                    f"AIHub 失效/不可用分组 Key 已自动删除: upstream={source['base_url']} "
                    f"count={deleted}"
                )
            stale_ids = {str(item["id"]) for item in stale_keys}
            keys = [item for item in keys if str(item.get("id")) not in stale_ids]
            if source.get("auto_create_pending"):
                # 关闭自动补齐后不再保留上一轮遗留的待补齐数量。
                source["auto_create_pending"] = 0
        rates = {str(key): value for key, value in (rates or {}).items()}
        known_group_names = {
            str(g.get("name") or "").strip().lower()
            for g in groups_by_id.values()
            if str(g.get("name") or "").strip()
        }
        known_group_names.update(
            str(entry.get("code") or "").strip().lower()
            for entry in hall.values()
            if str(entry.get("code") or "").strip()
        )
        entries = []
        for item in keys:
            if not isinstance(item, dict) or item.get("status") != "active" or not item.get("key"):
                continue
            group_id = item.get("group_id")
            if participation_reason(hall.get(str(group_id)) or {}):
                # 非“检测通过”的分组立即退出路由；Key 本身要等连续两轮确认
                # 才删除，避免大厅抖动造成反复建删。
                continue
            group = dict(groups_by_id.get(str(group_id)) or {})
            group.update(item.get("group") or {})
            if group_id is None or not group or group.get("status") not in (None, "", "active"):
                continue
            key_name = str(item.get("name") or "").strip()
            group_name = str(group.get("name") or "").strip()
            if (key_name and group_name
                    and key_name.lower() in known_group_names
                    and key_name.lower() != group_name.lower()):
                # 自动建的 Key 以原分组名命名；改绑到新分组后不再拼接旧分组前缀。
                label = group_name
            elif key_name and group_name and group_name.lower() not in key_name.lower():
                label = f"{key_name}-{group_name}"
            else:
                label = key_name or group_name
            rate = rates.get(str(group_id), group.get("rate_multiplier"))
            capabilities = self.routing_capabilities(group)
            hall_entry_value = hall.get(str(group_id)) or {}
            capabilities = self._apply_hall_capabilities(capabilities, hall_entry_value)
            image_only = bool(hall_entry_value.get("image_only"))
            image_price = hall_entry_value.get("image_price")
            cost_sort = _number_text(
                image_price if image_only and image_price is not None else rate
            )
            entries.append({
                "source_key_id": item.get("id"), "key": item["key"], "label": label,
                "sort": _number_text(rate),
                "key_name": key_name, "group_id": group_id,
                "group_name": group_name, "platform": group.get("platform", ""),
                "allow_image_generation": (
                    True if image_only else bool(group.get("allow_image_generation"))
                ),
                "routing_capabilities": capabilities,
                "effective_sort": (
                    cost_sort if image_only
                    else _number_text(hall_entry_value.get("effective_multiplier"))
                ),
            })
        await self._apply_group_model_cache(client, source, entries)
        # 已不参与号池的分组不再保留模型缓存，避免旧快照无限累积。
        active_group_keys = {str(entry.get("group_id")) for entry in entries}
        cache = source.get("group_model_cache")
        if isinstance(cache, dict):
            source["group_model_cache"] = {
                group_id: models for group_id, models in cache.items()
                if group_id in active_group_keys
            }
        return session, entries

    @staticmethod
    def _apply_hall_capabilities(capabilities, entry):
        """把大厅的降智 / 阶段失败信息合并进自动能力。"""
        capabilities = dict(capabilities or {})
        if not entry:
            return capabilities
        unhealthy = [
            model for model in entry.get("unhealthy_models") or []
            if str(model).strip()
        ]
        if entry.get("image_only"):
            # 图片分组只承接图片端点与生图模型；文本探测阶段失败不影响生图能力。
            image_prices = {}
            for tier, key in (("1k", "image_price"), ("2k", "image_price_2k"),
                              ("4k", "image_price_4k")):
                price = _multiplier(entry.get(key))
                if price is not None:
                    image_prices[tier] = price
            image_caps = {
                "platform": str(
                    capabilities.get("platform") or entry.get("platform") or "openai"
                ).strip().lower(),
                "endpoint_families": ["images"],
                "image_generation": True,
                "image_group": True,
                "image_prices": image_prices,
                "model_patterns": _image_model_patterns(None, entry),
                # 先用大厅卡片兜底；/v1/models 缓存存在时必须取真实全量模型列表，
                # 不能用大厅卡片子集预先过滤掉卡片未展示但实际支持的模型。
                "model_list_known": False,
            }
            if unhealthy:
                image_caps["rejected_models"] = sorted(
                    {str(model).lower() for model in unhealthy}
                )
            return image_caps
        if unhealthy:
            existing = list(capabilities.get("rejected_models") or ())
            merged = sorted({*existing, *[str(model).lower() for model in unhealthy]})
            capabilities["rejected_models"] = merged
        disabled = stage_disabled_families(entry)
        if disabled:
            families = capabilities.get("endpoint_families")
            if families:
                remaining = [family for family in families if family not in disabled]
                if remaining:
                    capabilities["endpoint_families"] = remaining
                    if "images" in disabled or "gemini_image" in disabled:
                        capabilities["image_generation"] = False
                # 全部端点都被屏蔽时保留原能力，交由 participation_reason 处理。
        return capabilities

    async def _apply_group_model_cache(self, client, source, entries):
        """拉取模型列表后，图片分组仍收敛到图片模型并只开放 images 端点。"""
        entries = await super()._apply_group_model_cache(client, source, entries)
        hall = source.get("hall_groups") or {}
        for item in entries:
            capabilities = item.get("routing_capabilities") or {}
            if not capabilities.get("image_group"):
                continue
            entry = hall.get(str(item.get("group_id"))) or {}
            capabilities["model_patterns"] = _image_model_patterns(
                capabilities.get("model_patterns"), entry,
            )
            capabilities["model_list_known"] = True
        return entries

    async def _delete_keys(self, client, source, session, keys, options=None):
        """删除 Key，全程限流。

        同步阶段的自动删除同样走限流：一次同步可能命中上百个待删 Key，
        不限速会直接把上游写接口打满而被阻塞。
        """
        throttle = WriteThrottle(write_delay(
            options, settings.key_pool_delete_delay,
        ))
        deleted = 0
        for index, item in enumerate(keys):
            await throttle.before()
            try:
                session, _ = await self._authorized_delete(
                    client, source, session, f"/api/v1/keys/{item['id']}"
                )
                deleted += 1
                throttle.on_success()
            except Exception as exc:
                logger.warning(
                    f"AIHub 不可用分组 Key 删除失败: upstream={source['base_url']} "
                    f"source_key_id={item['id']} error={exc}"
                )
                if is_rate_limited(exc):
                    throttle.on_rate_limited()
                    logger.warning(
                        f"AIHub 删除 Key 命中限流，本轮停止，剩余 "
                        f"{len(keys) - index - 1} 个留待下次同步: "
                        f"upstream={source['base_url']}"
                    )
                    break
        return session, deleted

    async def create_keys(self, client, source, session, group_ids, only_missing=False,
                          options=None):
        """建 Key：先解析目标分组，再交给限流创建流程。"""
        session, groups = await self.catalog(client, source, session)
        groups_by_id = {str(group["id"]): group for group in groups}
        selected = {str(group_id) for group_id in (group_ids or [])}
        if only_missing:
            targets = [group for group in groups if group["key_count"] == 0
                       and (not selected or str(group["id"]) in selected)]
        else:
            targets = [groups_by_id[group_id] for group_id in selected if group_id in groups_by_id]
        if not targets:
            raise PoolSyncError("没有需要创建 Key 的分组")
        return await self._create_for_groups(client, source, session, targets, options)

    async def _create_for_groups(self, client, source, session, targets, options=None):
        """逐个建 Key，遇到速率限制立即停止而不是继续重试。

        AIHub 对建 Key 接口有较严的频率限制。Sub2API 的基类实现会逐个重试，
        这既会放大限流窗口，也容易在建完后被下一轮同步删掉。这里对 429 做
        短路：记录错误并结束本轮，剩余分组留到下次操作或下一轮同步。
        """
        prefix = str((options or {}).get("name_prefix") or "").strip()[:40]
        throttle = WriteThrottle(write_delay(
            options, settings.key_pool_create_delay,
        ))
        progress = (options or {}).get("_progress")
        if progress:
            await progress(0, len(targets), 0, 0)
        created = []
        errors = []
        limit_reached = False
        for index, group in enumerate(targets):
            await throttle.before()
            name = f"{prefix}-{group['name']}"[:100] if prefix else str(group["name"])[:100]
            idempotency_key = f"pool-sync-key-{source['id']}-{group['id']}-{uuid.uuid4()}"
            try:
                session, item = await self._authorized_post(
                    client, source, session, "/api/v1/keys",
                    {"name": name, "group_id": group["id"]},
                    {"Idempotency-Key": idempotency_key},
                )
                created.append({
                    "group_id": group["id"], "group_name": group["name"],
                    "key_id": (item or {}).get("id"), "name": name,
                })
                throttle.on_success()
            except Exception as exc:
                errors.append({
                    "group_id": group["id"], "group_name": group["name"], "error": str(exc),
                })
                if is_rate_limited(exc):
                    throttle.on_rate_limited()
                    errors.append({
                        "group_id": None, "group_name": None,
                        "error": (
                            f"上游限流，已停止创建；剩余 "
                            f"{len(targets) - index - 1} 个分组请稍后重试"
                        ),
                    })
                    if progress:
                        await progress(index + 1, len(targets), len(created), len(errors))
                    break
                if _is_key_limit_error(exc):
                    limit_reached = True
                    errors.append({
                        "group_id": None, "group_name": None,
                        "error": (
                            f"上游 Key 数量已达上限，已停止创建；剩余 "
                            f"{len(targets) - index - 1} 个分组将通过改绑轮换覆盖"
                        ),
                    })
                    if progress:
                        await progress(index + 1, len(targets), len(created), len(errors))
                    break
            if progress:
                await progress(index + 1, len(targets), len(created), len(errors))
        return session, {"created": created, "errors": errors, "requested": len(targets),
                         "throttled": throttle.rate_limited > 0,
                         "limit_reached": limit_reached}

    # ------------------------------------------------------- 同步时自动建 Key / 改绑

    @staticmethod
    def _max_keys(source):
        try:
            configured = int(source.get("max_keys") or settings.aihub_max_keys or DEFAULT_MAX_KEYS)
        except (TypeError, ValueError):
            configured = DEFAULT_MAX_KEYS
        return max(1, configured)

    async def _rebind_key_group(self, client, source, session, key_id, group_id):
        return await self._authorized_put(
            client, source, session, f"/api/v1/keys/{key_id}/group",
            {"group_id": group_id},
        )

    @staticmethod
    def _group_platform(group, entry=None):
        if (entry or {}).get("image_only"):
            return IMAGE_GROUP_PLATFORM
        platform = str(
            (entry or {}).get("platform") or (group or {}).get("platform") or ""
        ).strip().lower()
        return platform or "other"

    @staticmethod
    def _pick_image_targets(items, quota, hall, model_cache=None):
        """图片配额内先覆盖全部图片模型，再按成本排序保留便宜分组。"""
        quota = min(max(0, quota), len(items))
        if quota >= len(items):
            return list(items)
        cache = model_cache if isinstance(model_cache, dict) else {}

        def models_of(item):
            cached = cache.get(str(item[1]))
            if isinstance(cached, list) and cached:
                return {str(m).strip().lower() for m in cached if str(m).strip()}
            entry = hall.get(str(item[1])) or {}
            return set(entry.get("image_models") or ())

        model_sets = {str(item[1]): models_of(item) for item in items}
        desired = set().union(*model_sets.values()) if model_sets else set()
        chosen = list(items[:quota])
        chosen_ids = {str(item[1]) for item in chosen}
        for _ in range(len(items)):
            covered = (
                set().union(*(model_sets[gid] for gid in chosen_ids))
                if chosen_ids else set()
            )
            missing = desired - covered
            if not missing:
                break
            covering = [
                item for item in items
                if str(item[1]) not in chosen_ids
                and model_sets[str(item[1])] & missing
            ]
            if not covering:
                break
            best = min(
                covering,
                key=lambda item: (
                    -len(model_sets[str(item[1])] & missing), item[0], str(item[1]),
                ),
            )
            best_models = model_sets[str(best[1])]
            best_pos = None
            best_cost = None
            for pos, item in enumerate(chosen):
                other_ids = chosen_ids - {str(item[1])}
                after = set().union(
                    *(model_sets[gid] for gid in other_ids),
                    best_models,
                )
                if len(desired - after) < len(missing):
                    if best_cost is None or item[0] > best_cost:
                        best_cost = item[0]
                        best_pos = pos
            if best_pos is None:
                break
            removed = chosen.pop(best_pos)
            chosen_ids.discard(str(removed[1]))
            chosen.append(best)
            chosen_ids.add(str(best[1]))
        return sorted(chosen, key=lambda item: (item[0], str(item[1])))

    @classmethod
    def _allocate_platform_targets(cls, groups_by_id, active_group_ids, hall,
                                   max_keys, excluded_ids=(), model_cache=None):
        """按平台做保底 + 比例配额分配，返回 (quotas, target_ids, ordered_targets, by_platform)。

        图片分组优先整体纳入上限内；只有图片分组本身超过上限时才按模型覆盖与
        单价筛选。其余平台再在剩余名额内做保底 + 比例分配。
        """
        by_platform = {}
        for group_id, group in groups_by_id.items():
            if group_id not in active_group_ids or group_id in excluded_ids:
                continue
            entry = hall.get(group_id) or {}
            if participation_reason(entry):
                continue
            platform = cls._group_platform(group, entry)
            by_platform.setdefault(platform, []).append(
                (_auto_create_rank(entry), group_id, group)
            )
        for items in by_platform.values():
            items.sort(key=lambda item: (item[0], item[1]))
        total = sum(len(items) for items in by_platform.values())
        if total <= max_keys:
            quotas = {platform: len(items) for platform, items in by_platform.items()}
        else:
            image_items = by_platform.get(IMAGE_GROUP_PLATFORM, [])
            image_quota = min(len(image_items), max_keys)
            quotas = {}
            if image_items:
                quotas[IMAGE_GROUP_PLATFORM] = image_quota
            remaining_max = max_keys - image_quota
            other_platforms = {
                platform: items for platform, items in by_platform.items()
                if platform != IMAGE_GROUP_PLATFORM
            }
            if remaining_max > 0 and other_platforms:
                if remaining_max <= len(other_platforms):
                    ordered = sorted(
                        other_platforms.items(),
                        key=lambda kv: (kv[1][0][0], kv[0]),
                    )
                    quotas.update({
                        platform: (1 if idx < remaining_max else 0)
                        for idx, (platform, _items) in enumerate(ordered)
                    })
                else:
                    floor_limit = min(
                        PLATFORM_QUOTA_FLOOR,
                        max(1, remaining_max // (len(other_platforms) * 2)),
                    )
                    quotas.update({
                        platform: min(len(items), floor_limit)
                        for platform, items in other_platforms.items()
                    })
                    remaining_budget = remaining_max - sum(
                        quotas[platform] for platform in other_platforms
                    )
                    rem_counts = {
                        platform: len(items) - quotas[platform]
                        for platform, items in other_platforms.items()
                        if len(items) > quotas[platform]
                    }
                    total_rem = sum(rem_counts.values())
                    if remaining_budget > 0 and total_rem > 0:
                        exact = {
                            platform: remaining_budget * count / total_rem
                            for platform, count in rem_counts.items()
                        }
                        added = {
                            platform: min(rem_counts[platform], int(val))
                            for platform, val in exact.items()
                        }
                        for platform, inc in added.items():
                            quotas[platform] += inc
                        leftover = remaining_budget - sum(added.values())
                        if leftover > 0:
                            remainders = sorted(
                                rem_counts.keys(),
                                key=lambda p: (
                                    exact[p] - int(exact[p]),
                                    rem_counts[p], p,
                                ),
                                reverse=True,
                            )
                            for platform in remainders:
                                if leftover <= 0:
                                    break
                                if quotas[platform] < len(other_platforms[platform]):
                                    quotas[platform] += 1
                                    leftover -= 1
            elif other_platforms:
                quotas.update({platform: 0 for platform in other_platforms})
        target_ids = set()
        ordered_targets = []
        for platform, items in by_platform.items():
            picked = (
                cls._pick_image_targets(
                    items, quotas.get(platform, 0), hall, model_cache,
                )
                if platform == IMAGE_GROUP_PLATFORM
                else items[:quotas.get(platform, 0)]
            )
            for rank, group_id, group in picked:
                target_ids.add(group_id)
                ordered_targets.append((rank, group_id, group, platform))
        ordered_targets.sort(key=lambda item: (item[0], item[1]))
        return quotas, target_ids, ordered_targets, by_platform

    async def _reconcile_keys_for_passed_groups(self, client, source, session,
                                                groups_by_id, active_group_ids,
                                                keys, stale_keys, hall):
        """在启用自动补齐时协调号池 Key：优先改绑复用，未满上限时再新建。

        1. 图片分组优先全部纳入，其余平台按保底 + 比例分配 ``max_keys``
           （默认 200）内的剩余名额，避免单一低价平台挤占全部槽位。
        2. 大厅连续两轮不通过/已下线的 active Key 优先改绑给未覆盖的目标分组；
           同组重复 Key、本地连续失败熔断 Key（优先同平台替补）以及超出平台
           配额或排名靠后的尾部 Key，均通过 ``PUT /api/v1/keys/{id}/group``
           改绑轮换。
        3. 账号未满上限时，在剩余配额内继续为缺失的目标分组自动建 Key。
        """
        now = time.time()
        max_keys = self._max_keys(source)
        cooldown_active = float(source.get("auto_create_cooldown_until") or 0) > now
        attempts = {
            str(group_id): attempt
            for group_id, attempt in (source.get("auto_create_attempts") or {}).items()
            if isinstance(attempt, dict)
            and now - float(attempt.get("at") or 0) < AUTO_CREATE_RETRY_COOLDOWN
        }
        rebind_cooldowns = {
            str(group_id): float(until)
            for group_id, until in (source.get("rebind_group_cooldowns") or {}).items()
            if float(until or 0) > now
        }
        excluded_ids = set(attempts) | set(rebind_cooldowns)
        stale_ids = {str(item["id"]) for item in stale_keys}
        covered_groups = {
            str(item.get("group_id"))
            for item in keys
            if isinstance(item, dict)
            and item.get("status") == "active"
            and item.get("group_id") is not None
            and str(item.get("id")) not in stale_ids
        }
        _quotas, target_ids, ordered_targets, by_platform = (
            self._allocate_platform_targets(
                groups_by_id, active_group_ids, hall, max_keys, excluded_ids,
                model_cache=source.get("group_model_cache"),
            )
        )
        uncovered_targets = [
            item for item in ordered_targets if item[1] not in covered_groups
        ]

        if not cooldown_active and (uncovered_targets or by_platform):
            runtime_health = source.get("_runtime_key_health")
            runtime_health = runtime_health if isinstance(runtime_health, dict) else {}

            stale_donors = [
                item for item in stale_keys
                if item.get("status") == "active"
            ]
            group_active_keys = {}
            for item in keys:
                if (not isinstance(item, dict) or item.get("id") is None
                        or item.get("group_id") is None
                        or item.get("status") != "active"
                        or str(item.get("id")) in stale_ids):
                    continue
                gid = str(item.get("group_id"))
                group_active_keys.setdefault(gid, []).append(item)

            duplicate_donors = []
            unhealthy_donors = []
            outranked_donors = []
            at_capacity = len(keys) >= max_keys
            for gid, group_items in group_active_keys.items():
                if len(group_items) > 1:
                    group_items.sort(
                        key=lambda it: (
                            int((runtime_health.get(it.get("key") or "") or {}).get("consecutive_failures") or 0),
                            bool((runtime_health.get(it.get("key") or "") or {}).get("cooled")),
                        )
                    )
                    duplicate_donors.extend(group_items[1:])
                primary = group_items[0]
                health = runtime_health.get(primary.get("key") or "") or {}
                failures = int(health.get("consecutive_failures") or 0)
                entry = hall.get(gid) or {}
                rank = _auto_create_rank(entry)
                platform = self._group_platform(groups_by_id.get(gid), entry)
                if health.get("cooled") and failures >= REBIND_UNHEALTHY_FAILURES:
                    unhealthy_donors.append((failures, rank, platform, primary))
                elif at_capacity and gid not in target_ids:
                    outranked_donors.append((rank, gid, primary))

            unhealthy_donors.sort(key=lambda item: (item[0], item[1]), reverse=True)
            outranked_donors.sort(key=lambda item: (item[0], item[1]), reverse=True)

            pairs = []
            used_target_ids = set()

            def _next_target(preferred_platform=None, allow_outside_quota=False):
                if preferred_platform:
                    for _rank, gid, group, plat in uncovered_targets:
                        if plat == preferred_platform and gid not in used_target_ids:
                            used_target_ids.add(gid)
                            return group
                    if allow_outside_quota:
                        for _rank, gid, group in by_platform.get(preferred_platform, ()):
                            if gid not in covered_groups and gid not in used_target_ids:
                                used_target_ids.add(gid)
                                return group
                for _rank, gid, group, _plat in uncovered_targets:
                    if gid not in used_target_ids:
                        used_target_ids.add(gid)
                        return group
                return None

            for donor in stale_donors:
                if len(pairs) >= REBIND_MAX_PER_ROUND:
                    break
                target = _next_target()
                if target is None:
                    break
                pairs.append((donor, target, "stale"))
            for donor in duplicate_donors:
                if len(pairs) >= REBIND_MAX_PER_ROUND:
                    break
                target = _next_target()
                if target is None:
                    break
                pairs.append((donor, target, "duplicate"))
            for _failures, _rank, donor_platform, donor in unhealthy_donors:
                if len(pairs) >= REBIND_MAX_PER_ROUND:
                    break
                target = _next_target(
                    preferred_platform=donor_platform, allow_outside_quota=True,
                )
                if target is None:
                    break
                pairs.append((donor, target, "unhealthy"))
            for _donor_rank, _gid, donor in outranked_donors:
                if len(pairs) >= REBIND_MAX_PER_ROUND:
                    break
                target = _next_target()
                if target is None:
                    break
                pairs.append((donor, target, "outranked"))

            if pairs:
                throttle = WriteThrottle(write_delay(
                    {"delay_seconds": settings.key_pool_create_delay},
                    settings.key_pool_create_delay,
                ))
                rebound = 0
                rebind_errors = 0
                for donor, target_group, reason in pairs:
                    await throttle.before()
                    old_gid = str(donor.get("group_id"))
                    target_gid = str(target_group["id"])
                    try:
                        session, _ = await self._rebind_key_group(
                            client, source, session, donor["id"], target_group["id"],
                        )
                        donor["group_id"] = target_group["id"]
                        donor.pop("group", None)
                        stale_ids.discard(str(donor["id"]))
                        attempts.pop(target_gid, None)
                        if reason == "unhealthy":
                            rebind_cooldowns[old_gid] = now + REBIND_UNHEALTHY_COOLDOWN
                        rebound += 1
                        throttle.on_success()
                    except Exception as exc:
                        rebind_errors += 1
                        attempts[target_gid] = {
                            "at": now, "error": str(exc)[:200],
                        }
                        logger.warning(
                            f"AIHub 改绑 Key 分组失败: upstream={source['base_url']} "
                            f"source_key_id={donor['id']} target_group={target_gid} "
                            f"reason={reason} error={exc}"
                        )
                        if is_rate_limited(exc):
                            throttle.on_rate_limited()
                            source["auto_create_cooldown_until"] = (
                                now + AUTO_CREATE_RATE_LIMIT_COOLDOWN
                            )
                            break
                if rebound:
                    logger.info(
                        f"AIHub 改绑 Key 分组完成: upstream={source['base_url']} "
                        f"rebound={rebound} errors={rebind_errors}"
                    )

        source["auto_create_attempts"] = attempts
        source["rebind_group_cooldowns"] = rebind_cooldowns

        remaining_stale = [
            item for item in stale_keys if str(item.get("id")) in stale_ids
        ]
        session, deleted = await self._delete_keys(client, source, session, remaining_stale)
        if deleted:
            logger.info(
                f"AIHub 失效/不可用分组 Key 已自动删除: upstream={source['base_url']} "
                f"count={deleted}"
            )
        remaining_stale_ids = {str(item["id"]) for item in remaining_stale}
        keys = [item for item in keys if str(item.get("id")) not in remaining_stale_ids]
        undeleted_count = max(0, len(remaining_stale) - deleted)

        if len(keys) + undeleted_count < max_keys:
            session, created = await self._auto_create_missing(
                client, source, session, groups_by_id, active_group_ids, keys, hall,
                max_keys=max(1, max_keys - undeleted_count),
                rebind_cooldowns=rebind_cooldowns,
            )
            if created:
                # 新建的 Key 只有列表接口会返回完整值，重新拉取一次让它们在
                # 本轮同步立即进入号池。
                session, keys = await self._fetch_all_keys(client, source, session)
        else:
            source["auto_create_pending"] = 0
        return session, keys

    async def _auto_create_missing(self, client, source, session, groups_by_id,
                                   active_group_ids, keys, hall,
                                   max_keys=None, rebind_cooldowns=None):
        """为“检测通过但没有 Key”的目标分组自动建 Key。"""
        if max_keys is None:
            max_keys = self._max_keys(source)
        remaining_slots = max(0, max_keys - len(keys))
        if remaining_slots <= 0:
            source["auto_create_pending"] = 0
            return session, 0
        counts = {}
        for item in keys:
            group_id = item.get("group_id") if isinstance(item, dict) else None
            if group_id is None or item.get("status") != "active":
                continue
            counts[str(group_id)] = counts.get(str(group_id), 0) + 1
        now = time.time()
        if float(source.get("auto_create_cooldown_until") or 0) > now:
            # 上一轮命中了账号级限流，冷却期内不再请求上游。
            return session, 0
        attempts = {
            str(group_id): attempt
            for group_id, attempt in (source.get("auto_create_attempts") or {}).items()
            if isinstance(attempt, dict)
            and now - float(attempt.get("at") or 0) < AUTO_CREATE_RETRY_COOLDOWN
        }
        blocked_rebind = {
            str(gid) for gid, until in (rebind_cooldowns or {}).items()
            if float(until or 0) > now
        }
        excluded_ids = set(attempts) | blocked_rebind
        _quotas, _target_ids, ordered_targets, _by_platform = (
            self._allocate_platform_targets(
                groups_by_id, active_group_ids, hall, max_keys, excluded_ids,
                model_cache=source.get("group_model_cache"),
            )
        )
        candidates = [
            (rank, group_id, group)
            for rank, group_id, group, _plat in ordered_targets
            if not counts.get(group_id)
        ]
        round_limit = min(AUTO_CREATE_MAX_PER_ROUND, remaining_slots)
        targets = [group for _rank, _group_id, group in candidates[:round_limit]]
        if not targets:
            source["auto_create_attempts"] = attempts
            source["auto_create_pending"] = 0
            source["auto_create_cooldown_until"] = 0
            return session, 0
        session, result = await self._create_for_groups(
            client, source, session, targets,
            {"delay_seconds": settings.key_pool_create_delay},
        )
        created = result.get("created") or []
        errors = result.get("errors") or []
        for item in created:
            attempts.pop(str(item.get("group_id")), None)
        for item in errors:
            group_id = item.get("group_id")
            if group_id in (None, ""):
                continue
            attempts[str(group_id)] = {
                "at": now, "error": str(item.get("error") or "")[:200],
            }
        source["auto_create_attempts"] = attempts
        source["auto_create_last_at"] = now
        source["auto_create_last_created"] = len(created)
        source["auto_create_last_error"] = str(
            next(
                (item.get("error") for item in errors if item.get("group_id") in (None, "")),
                (errors[0] if errors else {}).get("error") or "",
            )
        )
        if result.get("limit_reached"):
            source["auto_create_pending"] = 0
        else:
            effective_total = min(len(candidates), remaining_slots)
            source["auto_create_pending"] = max(0, effective_total - len(created))
        if result.get("throttled"):
            source["auto_create_cooldown_until"] = (
                now + AUTO_CREATE_RATE_LIMIT_COOLDOWN
            )
        else:
            source["auto_create_cooldown_until"] = 0
        if created:
            logger.info(
                f"AIHub 自动补齐 Key: upstream={source['base_url']} "
                f"created={len(created)} pending={source['auto_create_pending']}"
            )
        if errors:
            logger.warning(
                f"AIHub 自动补齐 Key 部分失败: upstream={source['base_url']} "
                f"failed={len(errors)} pending={source['auto_create_pending']} "
                f"error={source['auto_create_last_error']}"
            )
        return session, len(created)

    # ---------------------------------------------------------------- 分组目录

    async def catalog(self, client, source, session):
        session, keys = await self._fetch_all_keys(client, source, session)
        session, groups = await self._get(client, source, session, "/api/v1/groups/available")
        session, rates = await self._get(client, source, session, "/api/v1/groups/rates")
        session, hall = await self.hall_state(client, source, session)
        rates = {str(key): value for key, value in (rates or {}).items()}
        counts = {}
        active_counts = {}
        for item in keys:
            group_id = item.get("group_id") if isinstance(item, dict) else None
            if group_id is None:
                continue
            key = str(group_id)
            counts[key] = counts.get(key, 0) + 1
            if item.get("status") == "active":
                active_counts[key] = active_counts.get(key, 0) + 1
        catalog = []
        model_cache = source.get("group_model_cache")
        model_cache = model_cache if isinstance(model_cache, dict) else {}
        for group in groups or []:
            if not isinstance(group, dict) or group.get("status") not in (None, "", "active"):
                continue
            group_id = group.get("id")
            key = str(group_id)
            hall_item = hall.get(key) or {}
            if participation_reason(hall_item):
                # 大厅未收录、已下架或检测未通过的分组不进入目录，也就不会成
                # 为建 Key 的目标。
                continue
            capabilities = self.routing_capabilities(group)
            capabilities = self._apply_hall_capabilities(capabilities, hall_item)
            image_only = bool(hall_item.get("image_only"))
            if key in model_cache and capabilities and isinstance(model_cache[key], list):
                models = list(model_cache[key])
                configured = capabilities.get("model_patterns") or []
                if capabilities.get("model_list_known"):
                    models = _models_allowed_by_limits(models, configured)
                capabilities["model_patterns"] = (
                    _image_model_patterns(models, hall_item)
                    if image_only else models
                )
                capabilities["model_list_known"] = True
            effective = (
                hall_item.get("image_price") or hall_item.get("rate_multiplier")
                if image_only else hall_item.get("effective_multiplier")
            )
            catalog.append({
                "id": group_id, "name": group.get("name", ""),
                "platform": group.get("platform", ""),
                "image_group": image_only,
                "image_price_2k": hall_item.get("image_price_2k") if image_only else None,
                "image_price_4k": hall_item.get("image_price_4k") if image_only else None,
                "allow_image_generation": (
                    True if image_only else bool(group.get("allow_image_generation"))
                ),
                "routing_capabilities": capabilities,
                "rate_multiplier": _number_text(rates.get(key, group.get("rate_multiplier"))),
                "effective_multiplier": _number_text(effective),
                "key_count": counts.get(key, 0), "active_key_count": active_counts.get(key, 0),
                "hall_available": hall_item.get("available"),
                "hall_visible": hall_item.get("visible_in_hall"),
                "hall_detection_status": hall_item.get("detection_status", ""),
                "hall_cache_hit_rate": hall_item.get("cache_hit_rate"),
                "hall_success_rate": hall_item.get("success_rate"),
                "hall_unhealthy_models": list(hall_item.get("unhealthy_models") or ()),
                "hall_ttft_ms": hall_item.get("ttft_ms"),
            })
        return session, catalog
