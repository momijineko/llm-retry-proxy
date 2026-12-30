import time
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from retry_proxy.sync_adapters import ADAPTERS, PoolSyncError
from retry_proxy.sync_adapters.aihub import (AUTO_CREATE_MAX_PER_ROUND,
                                             AIHubAdapter,
                                             DEFAULT_REFERENCE_CACHE_HIT_RATE,
                                             IMAGE_GROUP_PLATFORM,
                                             badge_labels, effective_multiplier,
                                             hall_entry, media_labels_by_group,
                                             participation_reason,
                                             stage_disabled_families)

PARTICIPATION_EXCLUDED_STATUSES = (
    "detection_failed", "failed", "fail", "error", "insufficient_evidence",
    "not_configured", "suspected", "not_tested", "unknown",
)


def api_response(data=None, status=200):
    return httpx.Response(
        status, json={"code": 0, "message": "success", "data": data},
        request=httpx.Request("GET", "https://aihub.test"),
    )


def hall_response(items):
    return httpx.Response(
        200, json={"code": 0, "message": "success", "data": {
            "generated_at": "2026-11-05T07:10:19Z", "total": len(items),
            "items": items,
        }},
        request=httpx.Request("GET", "https://aihub.test"),
    )


def hall_item(group_id, *, available=True, status="passed", visible=True, code=None,
              stages=None, cards=None, cache_hit=None, rate=0.1, effective=None,
              success_rate=0.98, excluded_models=None, badges=None, reputation=None,
              supplier_image=False, image_price=None, no_detection=False,
              image_price_2k=None, image_price_4k=None):
    item = {
        "group_id": group_id,
        "code": code or f"G{group_id}",
        "platform": "openai",
        "rate_multiplier": rate,
        "available": available,
        "visible_in_hall": visible,
        "success_rates": {"1h": success_rate},
        "sla": success_rate,
        "long_context_pricing_enabled": False,
        "model_detection": None if no_detection else {
            "status": status, "applicable": True, "stages": stages or {},
        },
        "model_cards": [
            {"model": model, "health": health}
            for model, health in (cards or [])
        ],
    }
    if supplier_image:
        item["supplier_image"] = True
    if image_price is not None:
        item["image_price_1k"] = image_price
    if image_price_2k is not None:
        item["image_price_2k"] = image_price_2k
    if image_price_4k is not None:
        item["image_price_4k"] = image_price_4k
    if cache_hit is not None:
        item["range_cache"] = {
            "ready": True, "weighted_cache_hit_rate": cache_hit,
            "reference_cache_hit_rate": DEFAULT_REFERENCE_CACHE_HIT_RATE,
        }
        item["cache_hit_rate"] = f"{cache_hit * 100:.2f}%"
    if effective is not None:
        item["effective_multiplier"] = effective
    if excluded_models:
        item["_excluded"] = excluded_models
    if badges is not None:
        item["badges"] = badges
    if reputation is not None:
        item["reputation"] = reputation
    return item


def group(group_id, name=None, status="active"):
    return {
        "id": group_id, "name": name or f"G{group_id}", "platform": "openai",
        "status": status, "rate_multiplier": 0.1, "allow_image_generation": False,
    }


def key(key_id, group_id, key_value=None, status="active"):
    return {
        "id": key_id, "key": key_value or f"sk-key-{key_id}", "name": f"key{key_id}",
        "group_id": group_id, "status": status,
    }


class FakeAIHubClient:
    def __init__(self, groups, keys, hall, rates=None, media=None,
                 media_status=200):
        self.groups = groups
        self.keys = keys
        self.hall = hall
        self.rates = rates or {}
        self.media = media or {}
        self.media_status = media_status
        self.media_calls = []
        self.deleted = []
        self.created = []
        self.rebound = []
        self.post_errors = {}
        self.put_errors = {}
        self.hall_status = 200
        self.hall_headers = []

    async def get(self, url, params=None, headers=None, timeout=None):
        if url.endswith("/api/v2/public/providers"):
            self.hall_headers.append(dict(headers or {}))
            if self.hall_status != 200:
                return httpx.Response(
                    self.hall_status, json={"code": "HALL_AUTH_REQUIRED",
                                            "message": "Log in or provide a "
                                                       "read-only Hall API key"},
                    request=httpx.Request("GET", url),
                )
            return hall_response(self.hall)
        if url.endswith("/api/v2/public/providers/media"):
            requested = (params or {}).get("group_ids", "").split(",")
            self.media_calls.append(list(requested))
            if self.media_status != 200:
                return httpx.Response(
                    self.media_status, json={"code": self.media_status},
                    request=httpx.Request("GET", url),
                )
            return api_response({"items": [
                {"group_id": group_id, "badges": self.media[group_id]}
                for group_id in requested if group_id in self.media
            ]})
        if url.endswith("/api/v1/public/providers"):
            return httpx.Response(
                410, json={"code": 410,
                          "message": "Provider Hall V1 has been retired"},
                request=httpx.Request("GET", url),
            )
        if url.endswith("/api/v1/groups/available"):
            return api_response(self.groups)
        if url.endswith("/api/v1/groups/rates"):
            return api_response(self.rates)
        if url.endswith("/api/v1/keys"):
            return api_response({"items": list(self.keys), "total": len(self.keys)})
        if url.endswith("/v1/models"):
            return httpx.Response(
                200, json={"object": "list", "data": [{"id": "gpt-5.4"}]},
                request=httpx.Request("GET", url),
            )
        raise AssertionError(url)

    async def delete(self, url, headers=None, timeout=None):
        self.deleted.append(url.rsplit("/", 1)[-1])
        return api_response({})

    async def post(self, url, json=None, headers=None, timeout=None):
        if url.endswith("/api/v1/auth/refresh"):
            self.refreshes = getattr(self, "refreshes", 0) + 1
            return api_response({"access_token": "access-2",
                                 "refresh_token": "refresh-2"})
        if not url.endswith("/api/v1/keys"):
            raise AssertionError(url)
        group_id = json["group_id"]
        if group_id in self.post_errors:
            raise RuntimeError(self.post_errors[group_id])
        self.created.append(group_id)
        created_key = key(9000 + group_id, group_id, f"sk-created-{group_id}")
        created_key["name"] = json.get("name") or created_key["name"]
        self.keys.append(created_key)
        return api_response({"id": created_key["id"], "group_id": group_id})

    async def put(self, url, json=None, headers=None, timeout=None):
        if not url.endswith("/group") or "/api/v1/keys/" not in url:
            raise AssertionError(url)
        key_id = int(url.rsplit("/api/v1/keys/", 1)[-1].split("/", 1)[0])
        group_id = json["group_id"]
        if key_id in self.put_errors:
            raise RuntimeError(self.put_errors[key_id])
        self.rebound.append((key_id, group_id))
        for item in self.keys:
            if item.get("id") == key_id:
                item["group_id"] = group_id
                item.pop("group", None)
                break
        return api_response({"id": key_id, "group_id": group_id})


def source():
    return {
        "id": "source-aihub", "adapter": "aihub",
        "base_url": "https://aihub.test", "provider": "aihub",
    }


def session():
    return {"email": "user@example.com", "access_token": "access-1",
            "refresh_token": "refresh-1"}


class AIHubAdapterTests(unittest.IsolatedAsyncioTestCase):
    def test_adapter_is_registered(self):
        self.assertIsInstance(ADAPTERS["aihub"], AIHubAdapter)
        self.assertEqual(ADAPTERS["aihub"].label, "AIHub")

    # ------------------------------------------------------------ 有效倍率

    def test_effective_multiplier_matches_published_formula(self):
        # 用当前大厅参考命中率复现官方计算公式
        reference = DEFAULT_REFERENCE_CACHE_HIT_RATE
        self.assertAlmostEqual(
            effective_multiplier(0.045, 0.564),
            0.045 * (1 - 0.9 * 0.564) / (1 - 0.9 * reference), places=9,
        )
        # CH 等于参考命中率时不调整
        self.assertAlmostEqual(
            effective_multiplier(0.05, reference), 0.05, places=9,
        )
        # CH 高于参考值打折，低于参考值加价
        self.assertLess(effective_multiplier(0.05, 0.95), 0.05)
        self.assertGreater(effective_multiplier(0.05, 0.1), 0.05)
        # 缺少命中率时视为参考值
        self.assertAlmostEqual(effective_multiplier(0.05, None), 0.05, places=9)
        self.assertIsNone(effective_multiplier(None, 0.5))

    def test_effective_multiplier_prefers_published_value(self):
        entry = hall_entry(hall_item(1, rate=0.05, cache_hit=0.9, effective=0.0123))
        self.assertAlmostEqual(entry["effective_multiplier"], 0.0123, places=6)
        inferred = hall_entry(hall_item(1, rate=0.05, cache_hit=0.9))
        self.assertLess(inferred["effective_multiplier"], 0.05)

    def test_effective_multiplier_uses_hall_reference_when_available(self):
        low_ref = hall_entry(hall_item(1, rate=0.05, cache_hit=0.5))
        low_ref["cache_reference"] = 0.5
        # 参考命中率等于当前命中率时，有效倍率应等于名义倍率
        self.assertAlmostEqual(
            effective_multiplier(0.05, 0.5, reference=0.5), 0.05, places=9,
        )
        self.assertIsNotNone(low_ref["effective_multiplier"])

    # ------------------------------------------------------------ 筛选语义

    def test_available_is_not_a_participation_signal(self):
        # available 是探针瞬时状态，不能作为参与判定依据
        entry = hall_entry(hall_item(1, available=False))
        self.assertFalse(entry["available"])
        self.assertEqual(participation_reason(entry), "")
        self.assertEqual(
            participation_reason(hall_entry(hall_item(1, available=True))), "",
        )

    def test_participation_requires_passed_detection(self):
        self.assertEqual(participation_reason(hall_entry(hall_item(1))), "")
        self.assertEqual(
            participation_reason(hall_entry(hall_item(1, visible=False))),
            "大厅已下架",
        )
        self.assertEqual(participation_reason({}), "供应商大厅未收录")
        self.assertEqual(participation_reason(None), "供应商大厅未收录")
        for status in PARTICIPATION_EXCLUDED_STATUSES:
            self.assertIn(
                "模型检测未通过",
                participation_reason(hall_entry(hall_item(1, status=status))),
            )
        # 状态缺失同样不参与，避免未检测分组混入号池
        self.assertIn(
            "未检测",
            participation_reason(hall_entry(hall_item(1, status=""))),
        )

    def test_badge_labels_normalize_shapes(self):
        self.assertEqual(badge_labels("degraded"), ["degraded"])
        self.assertEqual(
            badge_labels([{"code": "degraded", "label": "降级"}]),
            ["degraded", "降级"],
        )
        self.assertEqual(badge_labels({"degraded": True}), ["degraded"])
        self.assertEqual(badge_labels({"degraded": False}), [])
        self.assertEqual(badge_labels(None), [])

    def test_degraded_badge_excludes_group(self):
        for badges in (["降级"], [{"code": "degraded", "label": "降级"}],
                       [{"downgraded": True}], ["images/degraded.svg"]):
            entry = hall_entry(hall_item(1, badges=badges))
            with self.subTest(badges=badges):
                self.assertIn("大厅标记降级", participation_reason(entry))

    def test_degraded_reputation_also_excludes_group(self):
        entry = hall_entry(hall_item(1, reputation={"level": "降级"}))
        self.assertIn("大厅标记降级", participation_reason(entry))

    def test_passed_or_unrelated_badges_keep_group(self):
        for badges in (["通过"], [{"code": "passed", "label": "通过"}], ["new"],
                       [{"type": "fast"}], []):
            entry = hall_entry(hall_item(1, badges=badges))
            with self.subTest(badges=badges):
                self.assertEqual(participation_reason(entry), "")

    async def test_media_badge_excludes_group_without_list_badge(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2)],
            keys=[key(11, 1), key(21, 2)],
            hall=[hall_item(1), hall_item(2)],
            media={"1": [{"code": "passed", "label": "通过"}],
                   "2": [{"code": "degraded", "label": "降级"}]},
        )
        src = source()

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(src["hall_degraded_count"], 1)
        self.assertIn(
            "大厅标记降级", src["hall_groups"]["2"]["blocked_reason"],
        )
        self.assertEqual(client.media_calls[0], ["1", "2"])

    async def test_media_failure_keeps_previous_badges(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1)],
            media={"1": [{"code": "degraded", "label": "降级"}]},
        )
        src = source()
        await adapter.fetch(client, src, session())
        self.assertEqual(src["hall_degraded_count"], 1)

        client.media_status = 503
        await adapter.fetch(client, src, session())
        # 角标接口失败时沿用上次结果，不能让分组突然回到号池
        self.assertEqual(src["hall_degraded_count"], 1)
        self.assertIn("503", src["hall_media_error"])
        self.assertIn(
            "大厅标记降级", src["hall_groups"]["1"]["blocked_reason"],
        )

    async def test_media_labels_normalized_from_mapping_payload(self):
        self.assertEqual(
            media_labels_by_group({"1": {"tags": ["降级"]}, "2": "通过"}),
            {"1": ["降级"], "2": ["通过"]},
        )
        self.assertEqual(
            media_labels_by_group({"items": [{"group_id": 3, "label": "degraded"}]}),
            {"3": ["degraded"]},
        )

    async def test_fetch_excludes_groups_with_degraded_badge(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2)],
            keys=[key(11, 1), key(21, 2)],
            hall=[hall_item(1, badges=["通过"]),
                  hall_item(2, badges=[{"code": "degraded", "label": "降级"}])],
        )
        src = source()

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(sorted(src["group_model_cache"]), ["1"])
        # 第一轮只登记，第二轮连续判定后才删除 Key
        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual(sorted(client.deleted), ["21"])
        self.assertEqual(src["hall_degraded_count"], 1)

    def test_participation_ignores_detection_stage_details(self):
        # 即使基础探测阶段已完成，只要大厅判定不是 passed 就不参与
        entry = hall_entry(hall_item(
            1, status="detection_failed",
            stages={"detection": {"published_state": "completed"},
                    "text": {"published_state": "failed"}},
        ))
        self.assertIn("模型检测未通过", participation_reason(entry))

    def test_stage_disabled_families_maps_text_and_image(self):
        entry = hall_entry(hall_item(
            1, stages={"text": {"published_state": "failed"},
                       "image": {"published_state": "completed"},
                       "detection": {"published_state": "completed"}},
        ))
        families = stage_disabled_families(entry)
        self.assertIn("chat", families)
        self.assertIn("responses", families)
        self.assertNotIn("images", families)

        image_failed = hall_entry(hall_item(
            1, stages={"text": {"published_state": "completed"},
                       "image": {"published_state": "failed"}},
        ))
        self.assertIn("images", stage_disabled_families(image_failed))

    # ------------------------------------------------------------ 同步行为

    async def test_fetch_deletes_keys_of_removed_groups_only(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(11, 1), key(21, 2), key(31, 3)],
            hall=[hall_item(1), hall_item(2, visible=False), hall_item(3)],
        )
        src = source()
        # 首次同步只登记不可用分组，不删除（需要连续两轮确认），但已下架分组
        # 立即退出路由
        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual(client.deleted, [])
        self.assertEqual([entry["group_id"] for entry in entries], [1, 3])

        # 第二轮确认后才删除已下架分组的 Key
        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual(client.deleted, ["21"])
        self.assertEqual([entry["group_id"] for entry in entries], [1, 3])

    async def test_fetch_removes_keys_of_groups_missing_from_hall(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(143)], keys=[key(11, 1), key(1431, 143)],
            # 143 只出现在 /groups/available，不在大厅快照里
            hall=[hall_item(1)],
        )
        src = source()

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(client.deleted, [])

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual(client.deleted, ["1431"])
        self.assertEqual([entry["group_id"] for entry in entries], [1])

    async def test_fetch_keeps_only_passed_detection_groups(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(11, 1), key(21, 2), key(31, 3)],
            hall=[hall_item(1), hall_item(2, status="suspected"),
                  hall_item(3, status="not_tested")],
        )
        src = source()

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(sorted(src["group_model_cache"]), ["1"])

        _, entries = await adapter.fetch(client, src, session())
        self.assertEqual(sorted(client.deleted), ["21", "31"])
        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(sorted(src["group_model_cache"]), ["1"])

    async def test_fetch_does_not_delete_when_availability_flaps(self):
        adapter = AIHubAdapter()
        src = source()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1, visible=False)],
        )
        await adapter.fetch(client, src, session())  # 第 1 轮：登记
        client.hall = [hall_item(1)]                 # 恢复可用
        await adapter.fetch(client, src, session())  # 第 2 轮：解除，不删
        self.assertEqual(client.deleted, [])

    async def test_fetch_keeps_keys_when_hall_cannot_be_read(self):
        adapter = AIHubAdapter()
        src = source()

        class FailingHallClient(FakeAIHubClient):
            async def get(self, url, params=None, headers=None, timeout=None):
                if url.endswith("/public/providers"):
                    return httpx.Response(503, text="<html>down</html>")
                return await super().get(url, params, headers, timeout)

        client = FailingHallClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1, visible=False)],
        )

        with self.assertRaises(PoolSyncError) as raised:
            await adapter.fetch(client, src, session())

        self.assertIn("供应商大厅", str(raised.exception))
        self.assertEqual(client.deleted, [])

    async def test_fetch_uses_cached_hall_snapshot_after_failure(self):
        adapter = AIHubAdapter()
        src = source()
        src["hall_groups"] = {"1": hall_entry(hall_item(1, visible=False)),
                              "2": hall_entry(hall_item(2))}
        src["hall_blocked_pending"] = {"1": "大厅已下架"}

        class FailingHallClient(FakeAIHubClient):
            async def get(self, url, params=None, headers=None, timeout=None):
                if url.endswith("/public/providers"):
                    return httpx.Response(503, json={"code": 503, "message": "down"})
                return await super().get(url, params, headers, timeout)

        client = FailingHallClient(
            groups=[group(1), group(2)], keys=[key(11, 1), key(21, 2)], hall=[],
        )

        _, entries = await adapter.fetch(client, src, session())

        self.assertEqual(client.deleted, ["11"])
        self.assertEqual([entry["group_id"] for entry in entries], [2])

    async def test_fetch_sends_hall_request_with_access_token(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1)],
        )

        await adapter.fetch(client, source(), session())

        # 大厅接口要求登录态，不能再用匿名请求
        self.assertEqual(client.hall_headers[0].get("Authorization"),
                         "Bearer access-1")

    async def test_fetch_reports_hall_auth_failure_with_hint(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1)],
        )
        client.hall_status = 401

        with self.assertRaises(PoolSyncError) as raised:
            await adapter.fetch(client, source(), session())

        message = str(raised.exception)
        self.assertIn("重新连接", message)
        # 401 是明确答复，不应因旧路径的 410 而掩盖
        self.assertIn("401", message)
        self.assertEqual(client.deleted, [])

    async def test_fetch_refreshes_token_once_when_hall_rejects_it(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)], hall=[hall_item(1)],
        )
        calls = []
        original_get = client.get

        async def get(url, params=None, headers=None, timeout=None):
            if url.endswith("/api/v2/public/providers"):
                calls.append(dict(headers or {}))
                if len(calls) == 1:
                    return httpx.Response(
                        401, json={"code": "INVALID_TOKEN", "message": "Invalid token"},
                        request=httpx.Request("GET", url),
                    )
            return await original_get(url, params, headers, timeout)

        client.get = get
        src = source()

        session_after, entries = await adapter.fetch(client, src, session())

        self.assertEqual([entry["group_id"] for entry in entries], [1])
        self.assertEqual(client.refreshes, 1)
        self.assertEqual(calls[-1].get("Authorization"), "Bearer access-2")
        self.assertEqual(session_after["access_token"], "access-2")

    # ------------------------------------------------------------ 能力合并

    async def test_fetch_rejects_unhealthy_models_only(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)],
            hall=[hall_item(1, cards=[("gpt-6.1-sol", "failed"),
                                      ("gpt-6-astra", "healthy"),
                                      ("gpt-6-luna", "insufficient")])],
        )

        _, entries = await adapter.fetch(client, source(), session())

        capabilities = entries[0]["routing_capabilities"]
        self.assertEqual(capabilities["rejected_models"], ["gpt-6.1-sol"])
        # insufficient 不是降智证据，保留可用
        self.assertNotIn("gpt-6-luna", capabilities["rejected_models"])

    async def test_fetch_disables_image_endpoint_when_image_stage_failed(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[key(11, 1)],
            hall=[hall_item(1, stages={
                "text": {"published_state": "completed"},
                "image": {"published_state": "failed"},
                "detection": {"published_state": "completed"},
            })],
        )

        _, entries = await adapter.fetch(client, source(), session())

        capabilities = entries[0]["routing_capabilities"]
        self.assertFalse(capabilities["image_generation"])
        self.assertNotIn("images", capabilities["endpoint_families"])
        self.assertIn("chat", capabilities["endpoint_families"])

    # ------------------------------------------------------------ 分组目录

    async def test_catalog_lists_only_passed_detection_groups(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3), group(4), group(5), group(6)],
            keys=[key(11, 1), key(31, 3)],
            hall=[
                hall_item(1, rate=0.05, cache_hit=0.9),
                hall_item(2, visible=False),
                hall_item(3, status="detection_failed"),
                hall_item(4, status="suspected"),
                hall_item(5, status="not_tested"),
                # 组 6 不在大厅快照中
            ],
            rates={"1": 0.05},
        )

        _, catalog = await adapter.catalog(client, source(), session())

        self.assertEqual([item["id"] for item in catalog], [1])
        self.assertEqual(catalog[0]["rate_multiplier"], "0.05")
        self.assertLess(float(catalog[0]["effective_multiplier"]), 0.05)
        self.assertTrue(catalog[0]["hall_available"])

    async def test_only_missing_skips_blocked_groups(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(11, 1)],
            hall=[hall_item(1), hall_item(2, visible=False), hall_item(3)],
        )

        _, result = await adapter.create_keys(
            client, source(), session(), [], only_missing=True,
        )

        self.assertEqual(client.created, [3])
        self.assertEqual(result["requested"], 1)

    async def test_delete_keys_is_throttled(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(11, 1), key(21, 2), key(31, 3)],
            hall=[hall_item(1), hall_item(2), hall_item(3)],
        )
        sleeps = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)

        with patch("retry_proxy.sync_adapters.base.asyncio.sleep", fake_sleep):
            _session, deleted = await adapter._delete_keys(
                client, source(), session(), [
                    {"id": 11}, {"id": 21}, {"id": 31},
                ], {"delay_seconds": 0.7},
            )

        self.assertEqual(deleted, 3)
        # 3 个删除 => 2 次间隔等待，第一次不等待
        self.assertEqual(sleeps, [0.7, 0.7])
        self.assertEqual(sorted(client.deleted), ["11", "21", "31"])

    async def test_delete_keys_stops_on_rate_limit(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[], hall=[hall_item(1)],
        )
        calls = []

        async def failing_delete(url, headers=None, timeout=None):
            calls.append(url)
            if len(calls) == 2:
                return httpx.Response(429, json={"message": "too many requests"},
                                      request=httpx.Request("DELETE", url))
            return api_response({})

        client.delete = failing_delete

        async def fake_sleep(seconds):
            return None

        with patch("retry_proxy.sync_adapters.base.asyncio.sleep", fake_sleep):
            _, deleted = await adapter._delete_keys(
                client, source(), session(),
                [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}],
            )

        # 第 2 个命中 429 后立刻停止，不再继续打第 3、4 个
        self.assertEqual(deleted, 1)
        self.assertEqual(len(calls), 2)

    async def test_create_keys_is_throttled(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[], hall=[hall_item(1), hall_item(2), hall_item(3)],
        )
        sleeps = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)

        with patch("retry_proxy.sync_adapters.base.asyncio.sleep", fake_sleep):
            _, result = await adapter.create_keys(
                client, source(), session(), [], only_missing=True,
                options={"delay_seconds": 1.2},
            )

        self.assertEqual(result["requested"], 3)
        self.assertEqual(sleeps, [1.2, 1.2])
        self.assertFalse(result["throttled"])

    async def test_create_keys_stops_immediately_on_rate_limit(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[],
            hall=[hall_item(1), hall_item(2), hall_item(3)],
        )
        client.post_errors = {2: "上游请求失败 (HTTP 429 Too Many Requests)"}

        _, result = await adapter.create_keys(
            client, source(), session(), [], only_missing=True,
        )

        # 命中限流后不再尝试后续分组，避免放大限流窗口
        self.assertEqual(client.created, [1])
        self.assertNotIn(3, client.created)
        self.assertEqual(len(result["created"]), 1)
        messages = " ".join(str(item.get("error") or "") for item in result["errors"])
        self.assertIn("限流", messages)
        self.assertIn("剩余 1 个分组", messages)

    # ------------------------------------------------------- 同步时自动补 Key

    async def test_auto_create_is_off_by_default(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2)], keys=[key(11, 1)],
            hall=[hall_item(1), hall_item(2)],
        )

        await adapter.fetch(client, source(), session())

        self.assertEqual(client.created, [])

    async def test_auto_create_fills_missing_groups_by_effective_cost(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3), group(4)],
            keys=[key(11, 1), key(41, 4, status="disabled")],
            hall=[
                hall_item(1, rate=0.05),
                hall_item(2, rate=0.3, effective=0.3),
                hall_item(3, rate=0.2, effective=0.02),
                hall_item(4, rate=0.4, effective=0.4),
            ],
        )
        state = source()
        state["auto_create_keys"] = True

        await adapter.fetch(client, state, session())

        # 组 1 已有启用 Key，组 4 只有停用 Key；其余按有效倍率从低到高
        self.assertEqual(client.created, [3, 2, 4])
        self.assertEqual(state["auto_create_pending"], 0)
        self.assertEqual(state["auto_create_last_created"], 3)

    async def test_auto_create_skips_blocked_and_inactive_groups(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3), group(4), group(5),
                    group(6, status="inactive")],
            keys=[],
            hall=[hall_item(1), hall_item(2, visible=False),
                  hall_item(3, status="detection_failed"),
                  hall_item(4, status="suspected"),
                  hall_item(5, status="not_tested"), hall_item(6)],
        )
        state = source()
        state["auto_create_keys"] = True

        await adapter.fetch(client, state, session())

        # 大厅下架、检测失败、疑似、未检测、非 active 的分组都不应建 Key
        self.assertEqual(client.created, [1])

    async def test_auto_create_skips_groups_missing_from_hall(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2)], keys=[], hall=[hall_item(1)],
        )
        state = source()
        state["auto_create_keys"] = True

        await adapter.fetch(client, state, session())

        self.assertEqual(client.created, [1])

    async def test_auto_create_limits_round_size(self):
        groups = [group(index) for index in range(1, 26)]
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=groups, keys=[], hall=[hall_item(item["id"]) for item in groups],
        )
        state = source()
        state["auto_create_keys"] = True

        with patch("retry_proxy.sync_adapters.base.asyncio.sleep", AsyncMock()):
            await adapter.fetch(client, state, session())

        self.assertEqual(len(client.created), AUTO_CREATE_MAX_PER_ROUND)
        self.assertEqual(
            state["auto_create_pending"], 25 - AUTO_CREATE_MAX_PER_ROUND,
        )

    async def test_auto_create_rate_limit_stops_and_cools_down(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)], keys=[],
            hall=[hall_item(1, effective=0.01), hall_item(2, effective=0.02),
                  hall_item(3, effective=0.03)],
        )
        client.post_errors = {2: "上游请求失败 (HTTP 429 Too Many Requests)"}
        state = source()
        state["auto_create_keys"] = True

        await adapter.fetch(client, state, session())

        self.assertEqual(client.created, [1])
        # 限流后剩余分组留到下一轮，失败分组进入冷却
        self.assertEqual(state["auto_create_pending"], 2)
        self.assertIn("2", state["auto_create_attempts"])
        self.assertIn("限流", state["auto_create_last_error"])
        # 上游按账号限流，整轮自动补齐进入冷却
        self.assertGreater(
            state["auto_create_cooldown_until"], time.time(),
        )

        client.created.clear()
        await adapter.fetch(client, state, session())

        # 冷却期内不再请求上游
        self.assertEqual(client.created, [])
        self.assertEqual(state["auto_create_pending"], 2)

        # 冷却到期后：冷却中的组 2 仍跳过，只补组 3
        state["auto_create_cooldown_until"] = 0
        await adapter.fetch(client, state, session())
        self.assertEqual(client.created, [3])
        self.assertEqual(state["auto_create_pending"], 0)

    async def test_auto_create_cooldown_expires_and_clears(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1)], keys=[], hall=[hall_item(1)],
        )
        state = source()
        state["auto_create_keys"] = True
        state["auto_create_attempts"] = {
            "1": {"at": time.time(), "error": "too many api keys created recently"},
        }

        await adapter.fetch(client, state, session())

        # 分组级冷却仍然生效，不会重复建 Key
        self.assertEqual(client.created, [])

        state["auto_create_attempts"] = {}
        await adapter.fetch(client, state, session())

        self.assertEqual(client.created, [1])
        self.assertEqual(state["auto_create_cooldown_until"], 0)

    # ------------------------------------------------------- 改绑与 200 上限

    async def test_auto_create_rebinds_stale_key_instead_of_delete_and_create(self):
        adapter = AIHubAdapter()
        stale_key = key(10, 1)
        stale_key["name"] = "G1"
        client = FakeAIHubClient(
            groups=[group(1), group(2)],
            keys=[stale_key],
            hall=[hall_item(1, status="detection_failed"), hall_item(2, rate=0.2)],
        )
        state = source()
        state["auto_create_keys"] = True

        # 第一轮仅记录 pending，不删不改绑
        await adapter.fetch(client, state, session())
        self.assertEqual(client.deleted, [])
        self.assertEqual(client.rebound, [])
        self.assertEqual(client.created, [2])

        # 组 3 新通过，组 1 连续两轮未通过 -> 直接把 key 10 改绑到组 3，不删不新建
        client.created.clear()
        client.groups.append(group(3))
        client.hall.append(hall_item(3, rate=0.1))
        _sess, entries = await adapter.fetch(client, state, session())

        self.assertEqual(client.rebound, [(10, 3)])
        self.assertEqual(client.deleted, [])
        self.assertEqual(client.created, [])
        self.assertEqual({e["group_id"] for e in entries}, {2, 3})
        rebound_entry = next(e for e in entries if e["group_id"] == 3)
        self.assertEqual(rebound_entry["label"], "G3")

    async def test_auto_create_respects_max_keys_and_rebinds_outranked_group(self):
        adapter = AIHubAdapter()
        # 已有 2 条 Key，达到上限 max_keys=2；组 3 有效倍率更低，应淘汰最贵的组 2
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3), group(4)],
            keys=[key(10, 1), key(20, 2)],
            hall=[
                hall_item(1, effective=0.2),
                hall_item(2, effective=0.9),
                hall_item(3, effective=0.1),
                hall_item(4, effective=1.5),
            ],
        )
        state = source()
        state["auto_create_keys"] = True
        state["max_keys"] = 2

        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            _sess, entries = await adapter.fetch(client, state, session())

        self.assertEqual(client.created, [])
        self.assertEqual(client.rebound, [(20, 3)])
        self.assertEqual(state["auto_create_pending"], 0)
        self.assertEqual({e["group_id"] for e in entries}, {1, 3})

    async def test_auto_create_rebinds_unhealthy_cooled_key_with_cooldown(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(10, 1, "sk-10"), key(20, 2, "sk-20")],
            hall=[
                hall_item(1, effective=0.1),
                hall_item(2, effective=0.2),
                hall_item(3, effective=0.8),
            ],
        )
        state = source()
        state["auto_create_keys"] = True
        state["max_keys"] = 2
        state["_runtime_key_health"] = {
            "sk-10": {"consecutive_failures": 4, "cooled": True},
            "sk-20": {"consecutive_failures": 0, "cooled": False},
        }

        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            _sess, entries = await adapter.fetch(client, state, session())

        # sk-10 连续失败且冷却中，即使组 1 名义有效倍率最低也会改绑到未覆盖的组 3
        self.assertEqual(client.rebound, [(10, 3)])
        self.assertIn("1", state["rebind_group_cooldowns"])
        self.assertEqual({e["group_id"] for e in entries}, {2, 3})

        # 下一轮即使组 3 暂时正常且组 1 更便宜，冷却期内也不会立刻乒乓切回组 1
        client.rebound.clear()
        state["_runtime_key_health"] = {}
        await adapter.fetch(client, state, session())
        self.assertEqual(client.rebound, [])

    async def test_rebind_rate_limit_stops_and_sets_cooldown(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[key(10, 1, "sk-10"), key(20, 2, "sk-20")],
            hall=[
                hall_item(1, effective=0.9),
                hall_item(2, effective=0.8),
                hall_item(3, effective=0.1),
            ],
        )
        client.put_errors[10] = "too many requests (429)"
        state = source()
        state["auto_create_keys"] = True
        state["max_keys"] = 2

        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            await adapter.fetch(client, state, session())

        self.assertEqual(client.rebound, [])
        self.assertGreater(state["auto_create_cooldown_until"], time.time())
        self.assertIn("3", state["auto_create_attempts"])

    async def test_auto_create_stops_immediately_on_key_limit_error(self):
        adapter = AIHubAdapter()
        client = FakeAIHubClient(
            groups=[group(1), group(2), group(3)],
            keys=[],
            hall=[
                hall_item(1, effective=0.1),
                hall_item(2, effective=0.2),
                hall_item(3, effective=0.3),
            ],
        )
        client.post_errors[2] = "maximum API key limit reached"
        state = source()
        state["auto_create_keys"] = True

        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            await adapter.fetch(client, state, session())

        self.assertEqual(client.created, [1])
        self.assertEqual(state["auto_create_pending"], 0)
        self.assertIn("2", state["auto_create_attempts"])
        self.assertNotIn("3", state["auto_create_attempts"])
        self.assertEqual(state["auto_create_cooldown_until"], 0)

    async def test_platform_quotas_guarantee_floor_and_proportional_share(self):
        # 模拟 7 个平台共 42 个 passed 分组，但 max_keys=20；即使 openai 最便宜
        # （0.01x），也不能把 20 个名额全占满，其余平台都应分到保底/比例名额。
        platforms = [
            ("openai", 18, 0.01),
            ("anthropic", 6, 0.5),
            ("deepseek", 5, 0.6),
            ("zhipu", 4, 0.7),
            ("kimi", 3, 0.8),
            ("gemini", 3, 0.9),
            ("grok", 3, 1.0),
        ]
        groups_list = []
        hall_list = []
        gid = 1
        for plat, count, base_rate in platforms:
            for idx in range(count):
                g = group(gid, name=f"{plat}-{idx}")
                g["platform"] = plat
                h = hall_item(gid, effective=base_rate + idx * 0.001)
                h["platform"] = plat
                groups_list.append(g)
                hall_list.append(h)
                gid += 1

        quotas, target_ids, _ordered, _by_plat = AIHubAdapter._allocate_platform_targets(
            {str(g["id"]): g for g in groups_list},
            {str(g["id"]) for g in groups_list},
            {str(h["group_id"]): hall_entry(h) for h in hall_list},
            max_keys=20,
        )
        self.assertEqual(sum(quotas.values()), 20)
        self.assertEqual(len(target_ids), 20)
        for plat, _count, _rate in platforms:
            self.assertGreaterEqual(quotas[plat], 1, f"{plat} 不应被饿死")
        self.assertGreater(quotas["openai"], quotas["grok"])

    async def test_reconcile_rebalances_skewed_pool_and_prefers_same_platform_on_unhealthy(self):
        adapter = AIHubAdapter()
        # 已有 4 条 openai Key 占满 max_keys=4；但大厅有 openai(3) + anthropic(3)
        # 按保底+比例各应得 2 个名额，因此应把 openai 尾部 2 条改绑给 anthropic。
        groups_list = []
        hall_list = []
        for gid in (1, 2, 3, 4):
            g = group(gid, name=f"oa-{gid}")
            g["platform"] = "openai"
            h = hall_item(gid, effective=0.05 * gid)
            h["platform"] = "openai"
            groups_list.append(g)
            hall_list.append(h)
        for gid in (101, 102, 103):
            g = group(gid, name=f"claude-{gid}")
            g["platform"] = "anthropic"
            h = hall_item(gid, effective=0.5 + 0.1 * (gid - 100))
            h["platform"] = "anthropic"
            groups_list.append(g)
            hall_list.append(h)

        client = FakeAIHubClient(
            groups=groups_list,
            keys=[key(1, 1, "sk-1"), key(2, 2, "sk-2"), key(3, 3, "sk-3"), key(4, 4, "sk-4")],
            hall=hall_list,
        )
        state = source()
        state["auto_create_keys"] = True
        state["max_keys"] = 4

        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            _sess, entries = await adapter.fetch(client, state, session())

        self.assertEqual(sorted(client.rebound), [(3, 102), (4, 101)])
        platforms_in_pool = [e["platform"] for e in entries]
        self.assertEqual(platforms_in_pool.count("openai"), 2)
        self.assertEqual(platforms_in_pool.count("anthropic"), 2)

        # 接下来若 anthropic 的 101 连续失败熔断，应优先改绑到同平台替补 103，而不是抢 openai
        client.rebound.clear()
        state["_runtime_key_health"] = {
            "sk-4": {"consecutive_failures": 5, "cooled": True},
        }
        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            _sess, entries = await adapter.fetch(client, state, session())

        self.assertEqual(client.rebound, [(4, 103)])
        platforms_in_pool = [e["platform"] for e in entries]
        self.assertEqual(platforms_in_pool.count("anthropic"), 2)


    def test_image_group_participation_exempts_detection_status(self):
        pure = hall_entry(hall_item(
            1102, no_detection=True, supplier_image=True, image_price=0.04,
            cards=[("gpt-image-2", "unknown")], rate=1.0,
        ))
        self.assertTrue(pure["image_only"])
        self.assertEqual(participation_reason(pure), "")
        self.assertAlmostEqual(pure["image_price"], 0.04)

        native = hall_entry(hall_item(
            36, status="detection_failed", image_price=None, rate=1.0,
            stages={"detection": {"published_state": "failed"},
                    "image": {"published_state": "failed"},
                    "text": {"published_state": "failed"}},
            cards=[("gpt-image-2.6-sunburst", "insufficient"),
                   ("gpt-image-2", "insufficient")],
        ))
        self.assertTrue(native["image_only"])
        self.assertEqual(participation_reason(native), "")

        # 未上架和降级角标仍然排除
        hidden = hall_entry(hall_item(
            2, visible=False, no_detection=True, supplier_image=True,
        ))
        self.assertEqual(participation_reason(hidden), "大厅已下架")
        degraded = hall_entry(hall_item(
            3, no_detection=True, supplier_image=True, badges=["degraded"],
        ))
        self.assertIn("大厅标记降级", participation_reason(degraded))
        # 文本分组不受影响
        self.assertIn("模型检测未通过", participation_reason(
            hall_entry(hall_item(4, status="not_tested"))
        ))

    async def test_image_group_fetch_capabilities_cost_sort_and_keep_keys(self):
        adapter = AIHubAdapter()
        img_cards = [
            ("gpt-image-2.6-sunburst", "healthy"),
            ("gpt-image-2.5-flare", "insufficient"),
        ]
        groups_list = [
            group(101, name="img-cheap"), group(102, name="img-mid"),
            group(1, name="text"),
        ]
        groups_list[0]["allow_image_generation"] = False
        groups_list[0]["rate_multiplier"] = 1.0
        groups_list[1]["rate_multiplier"] = 1.0
        hall_list = [
            hall_item(101, no_detection=True, supplier_image=True,
                      image_price=0.05, image_price_2k=0.06, image_price_4k=0.08,
                      rate=1.0, cards=img_cards),
            hall_item(102, status="detection_failed", image_price=0.02, rate=1.0,
                      stages={"image": {"published_state": "failed"}},
                      cards=img_cards),
            hall_item(1, rate=0.05),
        ]
        client = FakeAIHubClient(
            groups=groups_list,
            keys=[key(11, 101, "sk-i101"), key(12, 102, "sk-i102"),
                  key(1, 1, "sk-t1")],
            hall=hall_list,
        )
        state = source()
        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            _sess, entries = await adapter.fetch(client, state, session())
            # 连续两轮也不会被当作不可用 Key 删除
            _sess, entries = await adapter.fetch(client, state, session())

        self.assertEqual(client.deleted, [])
        by_group = {str(e["group_id"]): e for e in entries}
        self.assertEqual(set(by_group), {"1", "101", "102"})
        for gid, expected_sort in (("101", "0.05"), ("102", "0.02")):
            item = by_group[gid]
            caps = item["routing_capabilities"]
            self.assertTrue(item["allow_image_generation"])
            self.assertEqual(item["sort"], "1")
            self.assertEqual(item["effective_sort"], expected_sort)
            self.assertEqual(caps["endpoint_families"], ["images"])
            self.assertTrue(caps["image_generation"])
            self.assertTrue(caps["image_group"])
            # FakeAIHubClient 的 /v1/models 返回 gpt-5.4，会被过滤回图片模型
            self.assertTrue(all("image" in m for m in caps["model_patterns"]))
            self.assertTrue(caps["model_list_known"])
        self.assertEqual(
            by_group["101"]["routing_capabilities"]["image_prices"],
            {"1k": 0.05, "2k": 0.06, "4k": 0.08},
        )
        self.assertTrue(by_group["101"]["routing_capabilities"]["model_list_known"])
        self.assertFalse(by_group["1"]["routing_capabilities"].get("image_group", False))

        _sess, cat = await adapter.catalog(client, state, session())
        cat_img = {g["id"]: g for g in cat if g.get("image_group")}
        self.assertEqual(set(cat_img), {101, 102})
        self.assertTrue(all(g["allow_image_generation"] for g in cat_img.values()))
        self.assertEqual(cat_img[101]["routing_capabilities"]["endpoint_families"], ["images"])

    async def test_image_groups_have_separate_quota_bucket_and_cheap_rank(self):
        groups_by_id = {}
        hall = {}
        for idx in range(10):
            gid = idx + 1
            groups_by_id[str(gid)] = group(gid)
            hall[str(gid)] = hall_entry(hall_item(gid, rate=0.05 + idx * 0.01))
        for idx, price in enumerate((0.09, 0.02, 0.05, 0.2)):
            gid = 100 + idx
            groups_by_id[str(gid)] = group(gid)
            hall[str(gid)] = hall_entry(hall_item(
                gid, no_detection=True, supplier_image=True, image_price=price,
                cards=[("gpt-image-2", "healthy")],
            ))

        quotas, target_ids, ordered, by_platform = (
            AIHubAdapter._allocate_platform_targets(
                groups_by_id, set(groups_by_id), hall, max_keys=10,
            )
        )
        self.assertIn(IMAGE_GROUP_PLATFORM, by_platform)
        ordered_image_ids = [
            str(gid) for _rank, gid, _group in by_platform[IMAGE_GROUP_PLATFORM]
        ]
        self.assertEqual(
            ordered_image_ids, ["101", "102", "100", "103"],
        )  # 0.02 < 0.05 < 0.09 < 0.2
        image_quota = quotas[IMAGE_GROUP_PLATFORM]
        self.assertEqual(image_quota, 4)  # 可生图分组全部纳入，不受比例配额挤占
        for expected_gid in ordered_image_ids:
            self.assertIn(expected_gid, target_ids)
        image_ranks = [
            rank for rank, _gid, _group, plat in ordered
            if plat == IMAGE_GROUP_PLATFORM
        ]
        self.assertEqual(image_ranks, sorted(image_ranks))
        # 剩余名额仍按平台分配给文本 openai 分组
        self.assertEqual(quotas["openai"], 6)

    async def test_unhealthy_image_key_rebinds_to_image_group_not_text(self):
        adapter = AIHubAdapter()
        img_cards = [("gpt-image-2", "healthy")]
        groups_list = [group(1), group(2), group(3), group(4)]
        hall_list = [
            hall_item(1, no_detection=True, supplier_image=True, image_price=0.05,
                      cards=img_cards),
            hall_item(2, no_detection=True, supplier_image=True, image_price=0.06,
                      cards=img_cards),
            hall_item(3, rate=0.01, effective=0.01),
            hall_item(4, rate=0.02, effective=0.02),
        ]
        client = FakeAIHubClient(
            groups=groups_list,
            keys=[key(11, 1, "sk-img1"), key(44, 4, "sk-t4")],
            hall=hall_list,
        )
        state = source()
        state["auto_create_keys"] = True
        state["max_keys"] = 10
        state["_runtime_key_health"] = {
            "sk-img1": {"consecutive_failures": 5, "cooled": True},
        }
        with patch("retry_proxy.sync_adapters.aihub.settings.key_pool_create_delay", 0):
            await adapter.fetch(client, state, session())
        # 虽然文本组 3 倍率更低且也未覆盖，图片 Key 仍优先改绑到未覆盖图片组 2
        self.assertIn((11, 2), client.rebound)
        self.assertNotIn((11, 3), client.rebound)

    def test_image_target_allocation_covers_unique_models(self):
        groups_by_id = {}
        hall = {}
        # 3 个便宜的同质图片组（都只有 gpt-image-2），1 个贵但独有 2.6-flare 的组
        specs = [
            (1, 0.01, ["gpt-image-2"]),
            (2, 0.02, ["gpt-image-2"]),
            (3, 0.03, ["gpt-image-2"]),
            (4, 0.04, ["gpt-image-2", "gpt-image-2.6-flare"]),
        ]
        for gid, price, models in specs:
            groups_by_id[str(gid)] = group(gid)
            hall[str(gid)] = hall_entry(hall_item(
                gid, no_detection=True, supplier_image=True, image_price=price,
                cards=[(m, "healthy") for m in models],
            ))
        # 再加 10 个文本组；图片组数量超过 max_keys 时才会被筛选
        for gid in range(10, 20):
            groups_by_id[str(gid)] = group(gid)
            hall[str(gid)] = hall_entry(hall_item(gid, rate=0.05))

        quotas, target_ids, _ordered, _by = AIHubAdapter._allocate_platform_targets(
            groups_by_id, set(groups_by_id), hall, max_keys=3,
        )
        self.assertEqual(quotas[IMAGE_GROUP_PLATFORM], 3)
        self.assertEqual(quotas["openai"], 0)
        self.assertIn("4", target_ids)  # 贵但覆盖独有的 2.6-flare，不能被纯价格挤掉
        # 且其余名额仍保留最便宜的同质组
        self.assertIn("1", target_ids)
        self.assertNotIn("3", target_ids)

    def test_image_groups_are_included_before_other_platform_floor(self):
        groups_by_id = {}
        hall = {}
        for idx, platform in enumerate(("openai", "anthropic", "deepseek")):
            gid = idx + 1
            g = group(gid)
            g["platform"] = platform
            groups_by_id[str(gid)] = g
            h = hall_item(gid, rate=0.01 * (idx + 1))
            h["platform"] = platform
            hall[str(gid)] = hall_entry(h)
        for gid, price in ((101, 0.02), (102, 0.03)):
            groups_by_id[str(gid)] = group(gid)
            hall[str(gid)] = hall_entry(hall_item(
                gid, no_detection=True, supplier_image=True, image_price=price,
                cards=[("gpt-image-2", "healthy")],
            ))

        quotas, target_ids, _ordered, _by = AIHubAdapter._allocate_platform_targets(
            groups_by_id, set(groups_by_id), hall, max_keys=3,
        )
        self.assertEqual(quotas[IMAGE_GROUP_PLATFORM], 2)
        self.assertEqual(quotas["openai"], 1)
        self.assertEqual(quotas["anthropic"], 0)
        self.assertEqual(quotas["deepseek"], 0)
        self.assertEqual(target_ids, {"1", "101", "102"})

    async def test_image_group_model_patterns_use_full_model_cache(self):
        adapter = AIHubAdapter()
        cards = [("gpt-image-2", "healthy")]  # 大厅卡片只展示部分模型
        client = FakeAIHubClient(
            groups=[group(101, name="img")],
            keys=[key(11, 101, "sk-i101")],
            hall=[hall_item(101, no_detection=True, supplier_image=True,
                            image_price=0.02, cards=cards)],
        )
        state = source()
        state["group_model_cache"] = {
            "101": ["gpt-image-2", "gpt-image-2.6-flare", "gpt-image-2.5", "gpt-5.4"],
        }
        _sess, entries = await adapter.fetch(client, state, session())
        caps = entries[0]["routing_capabilities"]
        self.assertTrue(caps["model_list_known"])
        self.assertIn("gpt-image-2.6-flare", caps["model_patterns"])
        self.assertIn("gpt-image-2.5", caps["model_patterns"])
        self.assertNotIn("gpt-5.4", caps["model_patterns"])
