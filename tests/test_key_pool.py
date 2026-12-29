import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from retry_proxy.api import (classify_endpoint, classify_model_scope,
                             is_model_rejection_response, parse_request_model,
                             parse_request_session_id)
from retry_proxy.key_pool import (KeyEntry, KeyPool, _VIEW_LIMIT, headers_with_key,
                                  replace_key_pool)
from retry_proxy.retry import (KeyPoolWaitTimeout, RetryProxy, _key_available_for_status,
                               _key_failure_policy, _mark_key_failure, _pick_key,
                               _select_key_failure_status)


class KeyPoolStickyTests(unittest.TestCase):
    def test_model_list_representatives_are_grouped_by_group_id(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap-a", group_id="cheap"),
            KeyEntry("cheap-b", group_id="cheap"),
            KeyEntry("premium", group_id="premium"),
        ]
        pool.entries[1].routing_capabilities = {
            "model_list_known": True, "model_patterns": ("gpt-5.6",),
        }
        pool.finalize_entries()
        representatives = RetryProxy._model_list_representatives(pool)
        self.assertEqual({entry.group_id for entry in representatives}, {"cheap", "premium"})
        self.assertIn("cheap-b", {entry.key for entry in representatives})

    def test_model_list_payload_item_ids_are_read(self):
        self.assertEqual(
            RetryProxy._model_list_item_id({"id": "gpt-5.6"}), "gpt-5.6",
        )
        self.assertEqual(
            RetryProxy._model_list_item_id({"name": "models/gemini"}),
            "models/gemini",
        )

    def test_codex_session_id_is_extracted_from_client_metadata(self):
        body = json.dumps({
            "model": "gpt-5.6-sol",
            "prompt_cache_key": "cache-id",
            "client_metadata": {"session_id": "session-id", "thread_id": "thread-id"},
        }).encode()
        self.assertEqual(parse_request_session_id(body), "thread-id")

    def test_consecutive_cache_misses_cool_the_entire_group(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cold-1", "cold-1", sort="0.01", group_id="cold", group_name="Cold"),
            KeyEntry("cold-2", "cold-2", sort="0.01", group_id="cold", group_name="Cold"),
            KeyEntry("warm", "warm", sort="0.02", group_id="warm", group_name="Warm"),
        ]
        pool.finalize_entries()
        config = SimpleNamespace(
            key_cache_miss_threshold=3, key_cache_miss_min_input_tokens=1024,
            key_cache_miss_cooldown=3600, key_ttft_stale_after=300,
        )

        with patch("retry_proxy.key_pool.settings", config), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 0, "session"))
            self.assertFalse(pool.record_cache_usage(pool.entries[1], 4096, 0, "session"))
            self.assertTrue(pool.record_cache_usage(pool.entries[0], 4096, 0, "session"))
            self.assertEqual(pool.pick().group_id, "warm")

        self.assertEqual([entry.cooldown_until for entry in pool.entries[:2]], [3700, 3700])
        self.assertTrue(all(
            entry.last_failure_kind == "cache_miss" for entry in pool.entries[:2]
        ))

    def test_cache_hit_clears_streak_and_cache_only_circuit(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cold", "cold", sort="0.01", group_id="cold"),
            KeyEntry("warm", "warm", sort="0.02", group_id="warm"),
        ]
        pool.finalize_entries()
        config = SimpleNamespace(
            key_cache_miss_threshold=1, key_cache_miss_min_input_tokens=1024,
            key_cache_miss_cooldown=3600, key_ttft_stale_after=300,
        )

        with patch("retry_proxy.key_pool.settings", config), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertTrue(pool.record_cache_usage(pool.entries[0], 4096, 0, "session"))
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 1024, "session"))

        self.assertEqual(pool.entries[0].cooldown_until, 0)
        self.assertEqual(pool.entries[0].last_failure_kind, "")
        self.assertFalse(pool._cache_metrics)

    def test_manual_circuit_reset_clears_cached_view_failover_and_sticky_state(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="1", group_id="premium"),
        ]
        pool.finalize_entries()
        view = pool.for_request("gpt-test", "v1/responses", "responses", "")
        view.session_affinity = True
        cheap, premium = pool.entries
        future = 10**12
        cheap.cooldown_until = future
        cheap.consecutive_failures = 2
        cheap.last_failure_kind = "upstream"
        cheap.last_failure_status = 503
        view._current = premium
        view._sticky_until = future
        view._failover_floor = view._sort_value(premium)
        view._session_routes["session-1"] = {
            "current": premium,
            "sticky_until": future,
            "failover_floor": view._sort_value(premium),
            "last_used": 1,
        }

        reset = pool.reset_circuit(group_id="cheap")

        self.assertEqual(reset, [cheap])
        self.assertEqual(cheap.cooldown_until, 0)
        self.assertEqual(cheap.consecutive_failures, 0)
        self.assertEqual(cheap.last_failure_kind, "")
        self.assertIsNone(view._failover_floor)
        self.assertEqual(view._sticky_until, 0)
        self.assertFalse(view._session_routes)
        self.assertIs(view.pick(session_id="session-1"), cheap)

    def test_resetting_all_circuits_does_not_pin_highest_multiplier(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="1", group_id="premium"),
        ]
        pool.finalize_entries()
        pool._current = pool.entries[1]
        pool._sticky_until = 10**12
        for entry in pool.entries:
            entry.cooldown_until = 10**12

        pool.reset_circuit()

        self.assertIs(pool.pick(), pool.entries[0])

    def test_strategy_change_clears_sticky_and_failover_scheduler_state(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="1", group_id="premium"),
        ]
        pool.finalize_entries()
        premium = pool.entries[1]
        pool._current = premium
        pool._sticky_until = 10**12
        pool._failover_floor = pool._sort_value(premium)
        pool._balanced_group = "premium"
        pool._probe_cursor_group = "premium"
        pool._session_routes["session-1"] = {
            "current": premium,
            "sticky_until": 10**12,
            "failover_floor": pool._sort_value(premium),
            "last_used": 1,
        }

        pool.apply_settings("cost", 10, 0.5, 2, False)

        self.assertIsNone(pool._current)
        self.assertEqual(pool._sticky_until, 0)
        self.assertIsNone(pool._failover_floor)
        self.assertIsNone(pool._balanced_group)
        self.assertIsNone(pool._probe_cursor_group)
        self.assertFalse(pool._session_routes)
        self.assertIs(pool.pick(), pool.entries[0])

    def test_circuit_reset_clears_scheduler_anchors_in_cached_view(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="1", group_id="premium"),
        ]
        pool.finalize_entries()
        view = pool.for_request("gpt-test", "v1/responses", "responses", "")
        view._current = view.entries[1]
        view._sticky_until = 10**12
        view._balanced_group = "premium"
        view._probe_cursor_group = "premium"

        pool.reset_circuit()

        self.assertIsNone(view._current)
        self.assertEqual(view._sticky_until, 0)
        self.assertIsNone(view._balanced_group)
        self.assertIsNone(view._probe_cursor_group)
        self.assertIs(view.pick(), view.entries[0])

    def test_cache_miss_ignores_short_inputs_and_never_cools_only_group(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("only", "only", group_id="only")]
        pool.finalize_entries()
        config = SimpleNamespace(
            key_cache_miss_threshold=1, key_cache_miss_min_input_tokens=1024,
            key_cache_miss_cooldown=3600,
        )

        with patch("retry_proxy.key_pool.settings", config):
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 100, 0, "session"))
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 0, "session"))

        self.assertEqual(pool.entries[0].cooldown_until, 0)

    def test_cache_misses_require_one_continuous_session(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cold", "cold", group_id="cold"),
            KeyEntry("warm", "warm", group_id="warm"),
        ]
        pool.finalize_entries()
        config = SimpleNamespace(
            key_cache_miss_threshold=2, key_cache_miss_min_input_tokens=1024,
            key_cache_miss_cooldown=3600,
        )

        with patch("retry_proxy.key_pool.settings", config):
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 0))
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 0, "one"))
            self.assertFalse(pool.record_cache_usage(pool.entries[0], 4096, 0, "two"))

        self.assertEqual(pool.entries[0].cooldown_until, 0)

    def test_session_affinity_isolated_and_fails_over_by_rate(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.01", group_id="cheap"),
            KeyEntry("premium", "premium", sort="0.20", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "cost"
        pool.session_affinity = True

        session_a = pool.pick("session-a")
        session_b = pool.pick("session-b")
        self.assertEqual(session_a.group_id, "cheap")
        self.assertEqual(session_b.group_id, "cheap")
        pool.mark_success(session_a, session_id="session-a")
        pool.mark_success(pool.entries[1], session_id="session-b")

        pool.mark_cooldown(session_a, 30, status=503, session_id="session-a")
        self.assertEqual(pool.pick("session-a").group_id, "premium")
        self.assertEqual(pool.pick("session-b").group_id, "premium")
        # 策略优先：更便宜的 key 恢复可用后，最低倍率优先会重新选中它，
        # 会话粘性只在选出的候选内决定用哪个 key，不会把会话钉在贵分组。
        pool.mark_success(pool.entries[1], session_id="session-a")
        pool.mark_success(pool.entries[0], session_id="session-a")
        self.assertEqual(pool.pick("session-a").group_id, "cheap")

    def test_balanced_strategy_ignores_session_affinity_and_keeps_group_ttft_priority(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("slow-cheap", "slow-cheap", sort="0.01", group_id="slow"),
            KeyEntry("good", "good", sort="0.03", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 5
        pool.session_affinity = True
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60,
                                        key_ttft_hysteresis=0.1,
                                        key_ttft_confirmations=2)

        with patch("retry_proxy.key_pool.settings", fake_settings):
            selected = pool.pick("session-a")
            self.assertEqual(selected.group_id, "slow")
            pool.mark_success(selected, session_id="session-a")
            pool.record_ttft(selected, 5.6)
            self.assertEqual(pool.pick("session-a").group_id, "slow")
            pool.record_ttft(selected, 5.7)
            upgraded = pool.pick("session-a")
            self.assertEqual(upgraded.group_id, "good")
            pool.mark_success(upgraded, session_id="session-a")
            self.assertEqual(pool.pick("session-a").group_id, "good")

    def test_ttft_strategy_ignores_session_affinity_and_picks_fastest_group(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("slow-cheap", "slow-cheap", sort="0.01", group_id="slow"),
            KeyEntry("fast", "fast", sort="0.10", group_id="fast"),
        ]
        pool.finalize_entries()
        pool.strategy = "ttft"
        pool.session_affinity = True
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings):
            selected = pool.pick("session-a")
            self.assertEqual(selected.group_id, "slow")
            pool.mark_success(selected, session_id="session-a")
            pool.record_ttft(pool.entries[0], 12.0)
            pool.record_ttft(pool.entries[1], 2.0)
            self.assertEqual(pool.pick("session-a").group_id, "fast")

    def test_ttft_strategy_selects_fastest_group(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("fast", "fast", sort="0.10", group_id="fast"),
        ]
        pool.finalize_entries()
        pool.strategy = "ttft"
        pool.record_ttft(pool.entries[0], 8.0)
        pool.record_ttft(pool.entries[1], 1.0)

        self.assertEqual(pool.pick().group_id, "fast")

    def test_cache_strategy_switches_only_after_consecutive_low_hit_rates(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("warm", "warm", sort="0.10", group_id="warm"),
        ]
        pool.finalize_entries()
        pool.strategy = "cache"
        pool.target_cache_hit_rate = 0.5

        first = pool.pick()
        self.assertEqual(first.group_id, "cheap")
        pool.mark_success(first)
        pool.record_cache_usage(first, 2000, 0)
        self.assertEqual(pool.pick().group_id, "cheap")
        pool.record_cache_usage(first, 2000, 0)
        self.assertEqual(pool.pick().group_id, "cheap")
        pool.record_cache_usage(first, 2000, 0)

        second = pool.pick()
        self.assertEqual(second.group_id, "warm")
        pool.mark_success(second)
        pool.record_cache_usage(second, 2000, 1600)

        self.assertEqual(pool.pick().group_id, "warm")
        groups = pool._group_metrics(pool.entries)
        self.assertEqual(groups["cheap"]["cache_hit_rate"], 0.0)
        self.assertEqual(groups["warm"]["cache_hit_rate"], 0.8)

    def test_cache_strategy_resets_low_streak_after_an_acceptable_hit(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("warm", "warm", sort="0.10", group_id="warm"),
        ]
        pool.finalize_entries()
        pool.strategy = "cache"
        pool.target_cache_hit_rate = 0.5
        current = pool.pick()
        pool.mark_success(current)

        pool.record_cache_usage(current, 2000, 0)
        pool.record_cache_usage(current, 2000, 1200)
        pool.record_cache_usage(current, 2000, 0)
        pool.record_cache_usage(current, 2000, 0)

        self.assertEqual(pool.pick().group_id, "cheap")
        self.assertEqual(pool._metric("cheap")["cache_low_streak"], 2)

    def test_cache_strategy_gives_a_returning_group_a_fresh_confirmation_window(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("one", "one", sort="0.02", group_id="one"),
            KeyEntry("two", "two", sort="0.10", group_id="two"),
        ]
        pool.finalize_entries()
        pool.strategy = "cache"
        pool.target_cache_hit_rate = 0.5

        first = pool.pick()
        pool.mark_success(first)
        for _ in range(3):
            pool.record_cache_usage(first, 2000, 0)
        second = pool.pick()
        pool.mark_success(second)
        for _ in range(3):
            pool.record_cache_usage(second, 2000, 0)

        returning = pool.pick()
        self.assertEqual(returning.group_id, "one")
        pool.mark_success(returning)
        pool.record_cache_usage(returning, 2000, 0)

        self.assertEqual(pool.pick().group_id, "one")
        self.assertEqual(pool._metric("one")["cache_low_streak"], 1)

    def test_cache_strategy_keeps_sampling_when_only_short_inputs_are_seen(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("one", "one", sort="0.02", group_id="one"),
            KeyEntry("two", "two", sort="0.10", group_id="two"),
        ]
        pool.finalize_entries()
        pool.strategy = "cache"

        first = pool.pick()
        pool.mark_success(first)
        pool.record_cache_usage(first, 100, 0)

        self.assertEqual(pool.pick().group_id, "two")

    def test_cache_strategy_tracks_usage_without_session_and_breaks_rate_ties_by_cost(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="0.10", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "cache"

        self.assertFalse(pool.record_cache_usage(pool.entries[0], 1000, 500))
        self.assertFalse(pool.record_cache_usage(pool.entries[1], 2000, 1000))

        self.assertEqual(pool.pick().group_id, "cheap")
        status_pool = KeyPool([])
        status_pool._views[((), ("responses", "gpt-test"))] = pool
        pool._workload = ("responses", "gpt-test")
        status = status_pool.scheduler_status()[0]
        self.assertEqual(status["cache_hit_rate"], 0.5)
        self.assertEqual(status["cache_samples"], 1)
        self.assertEqual(len(status["cache_groups"]), 2)
        self.assertEqual(status_pool.cache_status()["cheap"]["hit_rate"], 0.5)
        self.assertEqual(status_pool.cache_status()["premium"]["input_tokens"], 2000)

    def test_balanced_strategy_uses_cache_hit_rate_within_same_cost_tier(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cold", "cold", sort="0.02", group_id="cold"),
            KeyEntry("warm", "warm", sort="0.02", group_id="warm"),
            KeyEntry("premium", "premium", sort="0.10", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_cache_hit_rate = 0.5

        first = pool.pick()
        self.assertEqual(first.group_id, "cold")
        pool.mark_success(first)
        pool.record_cache_usage(first, 2000, 0)
        self.assertEqual(pool.pick().group_id, "cold")
        pool.record_cache_usage(first, 2000, 0)
        self.assertEqual(pool.pick().group_id, "cold")
        pool.record_cache_usage(first, 2000, 0)
        second = pool.pick()
        self.assertEqual(second.group_id, "warm")
        pool.mark_success(second)
        pool.record_cache_usage(second, 2000, 1600)

        self.assertEqual(pool.pick().group_id, "warm")

    def test_balanced_does_not_upgrade_to_a_slower_pricier_group(self):
        # 上游整体首 Token 都在目标值之上时（目标 10s、实测 30s+），“更贵就升级”
        # 只会把请求刷到倍率更高、但并不更快的分组。
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.08", group_id="cheap"),
            KeyEntry("slow", "slow", sort="0.30", group_id="slow"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 10

        self.assertEqual(pool.pick().group_id, "cheap")
        # 先给更贵的分组一个更慢的实测值，再让当前分组连续变慢
        pool.record_ttft(pool.entries[1], 45.0)
        pool.record_ttft(pool.entries[0], 30.0)
        pool.record_ttft(pool.entries[0], 30.0)
        pool._sticky_until = 0

        self.assertEqual(pool.pick().group_id, "cheap")
        self.assertEqual(pool._balanced_group, "cheap")

    def test_balanced_upgrade_still_happens_when_pricier_group_is_faster(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.08", group_id="cheap"),
            KeyEntry("fast", "fast", sort="0.30", group_id="fast"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 10

        pool.pick()
        pool.record_ttft(pool.entries[1], 4.0)
        pool.record_ttft(pool.entries[0], 30.0)
        pool.record_ttft(pool.entries[0], 30.0)
        pool._sticky_until = 0

        self.assertEqual(pool.pick().group_id, "fast")

    def test_balanced_upgrades_to_unknown_pricier_group_for_sampling(self):
        # 更贵的分组还没有样本时保留旧行为，否则永远无法建立基线
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.08", group_id="cheap"),
            KeyEntry("unknown", "unknown", sort="0.30", group_id="unknown"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 10

        pool.pick()
        pool.record_ttft(pool.entries[0], 30.0)
        pool.record_ttft(pool.entries[0], 30.0)
        pool._sticky_until = 0

        self.assertEqual(pool.pick().group_id, "unknown")

    def test_cache_tier_tolerance_considers_adjacent_cost_tier(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("current", "current", sort="0.12", group_id="current"),
            KeyEntry("warmer", "warmer", sort="0.13", group_id="warmer"),
            KeyEntry("premium", "premium", sort="0.50", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_cache_hit_rate = 0.8

        view = pool.for_request("model-a", "v1/responses", "responses")
        view._balanced_group = "current"
        view._metrics["warmer"] = {
            **view._metric("warmer"),
            "cache_samples": 1, "cache_input_tokens": 1000,
            "cache_cached_tokens": 950, "cache_last_ts": 1.0,
        }
        view._current = view.entries[0]
        view.mark_success(view.entries[0])

        self.assertEqual(view.pick().group_id, "warmer")

    def test_cache_tier_tolerance_is_bounded_by_configured_window(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("current", "current", sort="0.12", group_id="current"),
            KeyEntry("toodear", "toodear", sort="0.50", group_id="toodear"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_cache_hit_rate = 0.8

        view = pool.for_request("model-a", "v1/responses", "responses")
        view._balanced_group = "current"
        view._metrics["toodear"] = {
            **view._metric("toodear"),
            "cache_samples": 1, "cache_input_tokens": 1000,
            "cache_cached_tokens": 1000, "cache_last_ts": 1.0,
        }
        view._current = view.entries[0]
        view.mark_success(view.entries[0])

        self.assertEqual(view.pick().group_id, "current")

    def test_ttft_strategy_blends_fresh_external_prior_with_local_samples(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("one", "one", sort="0.02", group_id="one"),
            KeyEntry("two", "two", sort="0.10", group_id="two"),
        ]
        pool.finalize_entries()
        pool.strategy = "ttft"
        pool.external_ttft_prior_strength = 2
        pool.prior_metrics = {
            "one": {"ttft": 2.0, "samples": 20, "last_ts": 90},
            "two": {"ttft": 6.0, "samples": 20, "last_ts": 90},
        }

        with patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.record_ttft(pool.entries[0], 8.0)
            pool.record_ttft(pool.entries[1], 3.0)
            groups = pool._group_metrics(pool.entries)

        self.assertAlmostEqual(groups["one"]["ttft"], 4.0)
        self.assertAlmostEqual(groups["two"]["ttft"], 5.0)
        self.assertEqual(groups["one"]["metric_source"], "blended")

    def test_ttft_strategy_can_disable_or_expire_external_prior(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("one", "one", group_id="one")]
        pool.finalize_entries()
        pool.strategy = "ttft"
        pool.prior_metrics = {
            "one": {"ttft": 2.0, "samples": 20, "last_ts": 90},
        }
        fake_settings = SimpleNamespace(key_ttft_stale_after=5)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertIsNone(pool._group_metrics(pool.entries)["one"]["ttft"])
            pool.external_ttft_prior_strength = 0
            pool.prior_metrics["one"]["last_ts"] = 100
            self.assertIsNone(pool._group_metrics(pool.entries)["one"]["ttft"])

    def test_balanced_strategy_upgrades_after_two_slow_samples(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("slow-cheap", "slow-cheap", sort="0.01", group_id="slow"),
            KeyEntry("good", "good", sort="0.03", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 5

        first = pool.pick()
        pool.record_ttft(first, 5.6)
        self.assertEqual(pool.pick().group_id, "slow")
        pool.record_ttft(first, 5.7)
        pool._sticky_until = 0
        self.assertEqual(pool.pick().group_id, "good")

    def test_balanced_strategy_keeps_group_inside_hysteresis_band(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="0.20", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 5

        selected = pool.pick()
        pool.record_ttft(selected, 5.2)
        pool.record_ttft(selected, 5.3)

        self.assertEqual(selected.group_id, "cheap")
        self.assertEqual(pool.pick().group_id, "cheap")

    def test_balanced_retests_and_recovers_cheaper_group(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 5
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60,
                                        key_ttft_hysteresis=0.1,
                                        key_ttft_confirmations=2)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_success(pool.entries[1])
        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=160):
            probe = pool.pick()
            self.assertEqual(probe.group_id, "cheap")
            pool.mark_success(probe)
            self.assertEqual(pool._current.group_id, "good")
        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=161):
            pool.record_ttft(probe, 4.4)

        self.assertEqual(pool._current.group_id, "cheap")
        self.assertEqual(pool._balanced_group, "cheap")
        self.assertEqual(pool._sticky_until, 281)

    def test_balanced_allows_only_one_inflight_cheaper_probe(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "good"
        pool._current = pool.entries[1]
        pool._next_probe_at = 100
        fake_settings = SimpleNamespace(key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertEqual(pool.pick().group_id, "cheap")
            self.assertEqual(pool.pick().group_id, "good")

    def test_balanced_retests_inside_fixed_sticky_window(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "good"
        pool._current = pool.entries[1]
        pool._sticky_until = 220
        pool._next_probe_at = 160
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings):
            with patch("retry_proxy.key_pool.time.time", return_value=159):
                self.assertEqual(pool.pick().group_id, "good")
                self.assertEqual(pool._metric("cheap")["probe_reserved_until"], 0)
                self.assertEqual(pool._sticky_until, 220)
            with patch("retry_proxy.key_pool.time.time", return_value=160):
                self.assertEqual(pool.pick().group_id, "cheap")
                self.assertGreater(pool._metric("cheap")["probe_reserved_until"], 160)
                self.assertEqual(pool._sticky_until, 220)

    def test_balanced_probe_cursor_advances_across_expired_window(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap-1", "cheap-1", sort="0.02", group_id="cheap-1"),
            KeyEntry("cheap-2", "cheap-2", sort="0.03", group_id="cheap-2"),
            KeyEntry("current", "current", sort="0.10", group_id="current"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "current"
        pool._current = pool.entries[2]
        pool._sticky_until = 150
        pool._next_probe_at = 100
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            first_probe = pool.pick()
            self.assertEqual(first_probe.group_id, "cheap-1")
            pool.mark_cooldown(first_probe, 30, status=503)
            fallback = pool.pick()
            self.assertEqual(fallback.group_id, "current")
            pool.mark_success(fallback)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=160):
            self.assertLess(pool._sticky_until, 160)
            self.assertEqual(pool.pick().group_id, "cheap-2")

    def test_balanced_external_weight_prioritizes_faster_probe_candidate(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap-1", "cheap-1", sort="0.01", group_id="cheap-1"),
            KeyEntry("cheap-2", "cheap-2", sort="0.02", group_id="cheap-2"),
            KeyEntry("cheap-3", "cheap-3", sort="0.03", group_id="cheap-3"),
            KeyEntry("current", "current", sort="0.10", group_id="current"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.external_retest_weight = 1.0
        pool.prior_metrics = {
            "cheap-1": {"ttft": 8.0, "samples": 10, "last_ts": 100},
            "cheap-2": {"ttft": 4.0, "samples": 10, "last_ts": 100},
            "cheap-3": {"ttft": 1.0, "samples": 10, "last_ts": 100},
        }
        pool._balanced_group = "current"
        pool._current = pool.entries[3]
        pool._next_probe_at = 100
        fake_settings = SimpleNamespace(
            key_ttft_retest_interval=60, key_ttft_stale_after=300,
        )

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertEqual(pool.pick().group_id, "cheap-3")

    def test_zero_or_stale_external_weight_keeps_cost_probe_order(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap-1", "cheap-1", sort="0.01", group_id="cheap-1"),
            KeyEntry("cheap-2", "cheap-2", sort="0.02", group_id="cheap-2"),
            KeyEntry("current", "current", sort="0.10", group_id="current"),
        ]
        pool.finalize_entries()
        candidates = list(pool._group_metrics(pool.entries).items())[:2]
        pool.prior_metrics = {
            "cheap-1": {"ttft": 8.0, "samples": 10, "last_ts": 100},
            "cheap-2": {"ttft": 1.0, "samples": 10, "last_ts": 100},
        }

        pool.external_retest_weight = 0
        self.assertEqual(
            [key for key, _ in pool._ordered_probe_candidates(candidates, 100)],
            ["cheap-1", "cheap-2"],
        )
        pool.external_retest_weight = 1
        with patch("retry_proxy.key_pool.settings", SimpleNamespace(
                key_ttft_stale_after=300,
        )):
            self.assertEqual(
                [key for key, _ in pool._ordered_probe_candidates(candidates, 400)],
                ["cheap-1", "cheap-2"],
            )

    def test_slow_successful_recovery_probe_keeps_current_anchor(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("current", "current", sort="0.05", group_id="current"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 5
        pool._balanced_group = "current"
        pool._current = pool.entries[1]
        pool._next_probe_at = 100
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60,
                                        key_ttft_hysteresis=0.1,
                                        key_ttft_confirmations=2)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            probe = pool.pick()
            pool.mark_success(probe)
            pool.record_ttft(probe, 4.6)

        self.assertEqual(pool._current.group_id, "current")
        self.assertEqual(pool._balanced_group, "current")
        self.assertEqual(pool._metric("cheap")["next_probe_at"], 400)

    def test_balanced_sticky_window_does_not_block_failed_key_failover(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "cheap"
        pool._current = pool.entries[0]
        pool._sticky_until = 200
        pool.entries[0].cooldown_until = 150
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertEqual(pool.pick().group_id, "good")

    def test_failed_candidate_does_not_create_or_renew_sticky_window(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            candidate = pool.pick()
            pool.mark_cooldown(candidate, 30, status=503)

        self.assertIsNone(pool._current)
        self.assertEqual(pool._sticky_until, 0.0)

    def test_successful_candidate_starts_and_renews_sticky_window(self):
        pool = KeyPool([("key", "key")])
        entry = pool.entries[0]
        fake_settings = SimpleNamespace(key_sticky=120)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_success(entry)

        self.assertIs(pool._current, entry)
        self.assertEqual(pool._sticky_until, 220)

    def test_balanced_success_does_not_extend_fixed_window(self):
        pool = KeyPool([("key", "key")])
        pool.strategy = "balanced"
        entry = pool.entries[0]
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_success(entry)
        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=150):
            self.assertIs(pool.pick(), entry)
            pool.mark_success(entry)

        self.assertEqual(pool._sticky_until, 220)

    def test_failed_sticky_group_only_fails_over_to_same_or_higher_rate(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("current", "current", sort="0.05", group_id="current"),
            KeyEntry("premium", "premium", sort="0.08", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "current"
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_success(pool.entries[1])
            current = pool.pick()
            pool.mark_cooldown(current, 30, status=503)
            fallback = pool.pick()

        self.assertEqual(fallback.group_id, "premium")
        self.assertEqual(pool._failover_floor, pool._sort_value(current))
        self.assertEqual(pool._sticky_until, 0.0)

    def test_failed_cheaper_recovery_probe_returns_to_current_rate(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("current", "current", sort="0.05", group_id="current"),
            KeyEntry("premium", "premium", sort="0.08", group_id="premium"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "current"
        pool._current = pool.entries[1]
        pool._sticky_until = 90
        fake_settings = SimpleNamespace(key_sticky=120, key_ttft_stale_after=300,
                                        key_ttft_retest_interval=60)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            probe = pool.pick()
            self.assertEqual(probe.group_id, "cheap")
            pool.mark_cooldown(probe, 30, status=503)
            fallback = pool.pick()

        self.assertEqual(fallback.group_id, "current")
        self.assertEqual(pool._failover_floor, pool._sort_value(fallback))

    def test_successful_failover_clears_rate_floor(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("premium", "premium", sort="0.08", group_id="premium"),
        ]
        pool.finalize_entries()
        pool._failover_floor = pool._sort_value(pool.entries[1])
        fake_settings = SimpleNamespace(key_sticky=120)

        with patch("retry_proxy.key_pool.settings", fake_settings), \
                patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_success(pool.entries[1])

        self.assertIsNone(pool._failover_floor)
        self.assertIs(pool._current, pool.entries[1])

    def test_failed_cheaper_probe_resets_recovery_and_defers_retest(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "good"
        metric = pool._metric("cheap")
        metric["recovery_streak"] = 1

        with patch("retry_proxy.key_pool.time.time", return_value=100):
            pool.mark_cooldown(pool.entries[0], 30, status=503)

        self.assertEqual(metric["recovery_streak"], 0)
        self.assertEqual(metric["next_probe_at"], 400)
        self.assertEqual(metric["probe_reserved_until"], 0)

    def test_request_views_isolate_ttft_by_endpoint_and_model(self):
        pool = KeyPool(["one", "two"])
        pool.strategy = "ttft"
        chat = pool.for_request("model-a", "v1/chat/completions", "chat")
        responses = pool.for_request("model-a", "v1/responses", "responses")

        chat.record_ttft(chat.entries[0], 1.0)

        self.assertEqual(chat._metric("one")["samples"], 1)
        self.assertEqual(responses._metrics, {})

    def test_scheduler_status_reports_workload_and_recovery_state(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.02", group_id="cheap", group_name="Cheap"),
            KeyEntry("good", "good", sort="0.05", group_id="good", group_name="Good"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        view = pool.for_request("model-a", "v1/chat/completions", "chat")
        cheap = view.pick()
        view.record_ttft(cheap, 6.0)
        view.record_ttft(cheap, 6.0)

        status = pool.scheduler_status()

        self.assertEqual(len(status), 1)
        self.assertEqual(status[0]["endpoint_family"], "chat")
        self.assertEqual(status[0]["model"], "model-a")
        self.assertEqual(status[0]["current_group_name"], "Good")
        self.assertEqual(status[0]["cheaper_groups"][0]["group_name"], "Cheap")

    def test_scheduler_status_follows_new_candidates_without_dropping_view(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("first", "first", group_id="first", group_name="First",
                     routing_capabilities={
                         "endpoint_families": ["chat"],
                         "model_patterns": ["model-a"],
                         "model_list_known": True,
                     }),
            KeyEntry("second", "second", group_id="second", group_name="Second",
                     routing_capabilities={
                         "endpoint_families": ["chat"],
                         "model_patterns": ["model-a"],
                         "model_list_known": True,
                     }),
        ]
        pool.finalize_entries()
        first_view = pool.for_request("model-a", "v1/chat/completions", "chat")
        first_view.mark_success(first_view.entries[0])
        pool.entries[0].routing_capabilities["rejected_models"] = ("model-a",)
        latest_view = pool.for_request("model-a", "v1/chat/completions", "chat")
        latest_view.mark_success(latest_view.entries[0])

        status = pool.scheduler_status()

        # 候选集合变化时只换 entries，不再新建视图，避免调度状态被清零
        self.assertIs(first_view, latest_view)
        self.assertEqual([entry.group_name for entry in latest_view.entries], ["Second"])
        self.assertEqual(len(status), 1)
        self.assertEqual(status[0]["model"], "model-a")
        self.assertEqual(status[0]["current_group_name"], "Second")

    def test_candidate_change_in_sync_keeps_ttft_learning(self):
        # 号池每轮同步可能增删 Key，签名随之变化；首 Token 样本必须保留，
        # 否则“兼顾三者”每次同步都退回纯倍率轮询。
        pool = KeyPool([], "aihub")
        pool.entries = [
            KeyEntry("cheap", "cheap", sort="0.08", group_id="cheap", group_name="Cheap"),
            KeyEntry("slow", "slow", sort="0.30", group_id="slow", group_name="Slow"),
        ]
        for entry in pool.entries:
            entry.routing_capabilities = {"endpoint_families": ["responses"]}
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool.target_ttft_s = 10

        view = pool.for_request("model-a", "v1/responses", "responses")
        cheap = view.pick()
        view.record_ttft(cheap, 33.0)
        view.record_ttft(cheap, 33.0)
        self.assertEqual(view._metric("cheap")["samples"], 2)

        # 模拟下一轮同步新增一个 Key
        pool.entries.append(
            KeyEntry("extra", "extra", sort="0.5", group_id="extra", group_name="Extra")
        )
        pool.entries[-1].routing_capabilities = {"endpoint_families": ["responses"]}
        pool.finalize_entries()
        resumed = pool.for_request("model-a", "v1/responses", "responses")

        self.assertIs(resumed, view)
        self.assertEqual(len(resumed.entries), 3)
        self.assertEqual(resumed._metric("cheap")["samples"], 2)
        self.assertEqual(
            resumed._group_metrics(resumed.entries)["cheap"]["ttft"], 33.0,
        )
        self.assertEqual(len(pool._views), 1)

    def test_live_replacement_drops_removed_entries_but_keeps_view_metrics(self):
        # 同步删 Key 时不能丢掉整个视图，否则该端点/模型的首 Token 学习归零
        pools = {"https://upstream.test": KeyPool([("same", "same"), ("gone", "gone")])}
        pool = pools["https://upstream.test"]
        view = pool.for_request("model-a", "v1/responses", "responses")
        view.record_ttft(pool.entries[0], 12.0)

        replace_key_pool(
            "https://upstream.test", KeyPool([("same", "same")]), pools,
        )

        live = pools["https://upstream.test"]
        resumed = live.for_request("model-a", "v1/responses", "responses")
        self.assertIs(resumed, view)
        self.assertEqual([entry.key for entry in resumed.entries], ["same"])
        self.assertEqual(resumed._metric("same")["samples"], 1)

    def test_request_views_are_capped(self):
        pool = KeyPool(["one"])
        for index in range(_VIEW_LIMIT + 20):
            pool.for_request(f"model-{index}", "v1/responses", "responses")

        self.assertEqual(len(pool._views), _VIEW_LIMIT)

    def test_group_members_share_ttft_samples(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("one", "one", group_id="group"),
            KeyEntry("two", "two", group_id="group"),
        ]
        pool.finalize_entries()

        pool.record_ttft(pool.entries[0], 2.5)

        self.assertEqual([entry.ttft_ewma for entry in pool.entries], [2.5, 2.5])
        self.assertEqual([entry.ttft_samples for entry in pool.entries], [1, 1])

    def test_live_replacement_preserves_runtime_health_for_unchanged_keys(self):
        previous = KeyPool([("same", "old"), ("removed", "removed")])
        previous.entries[0].cooldown_until = 500
        previous.entries[0].total_fail = 4
        previous.entries[0].consecutive_failures = 2
        previous.entries[0].last_failure_status = 429
        previous._current = previous.entries[0]
        previous._sticky_until = 300
        pools = {"https://upstream.test": previous}

        replacement = KeyPool([("same", "new"), ("added", "added")])
        replace_key_pool("https://upstream.test/", replacement, pools)

        current = pools["https://upstream.test"]
        self.assertEqual(current.entries[0].label, "new")
        self.assertEqual(current.entries[0].cooldown_until, 500)
        self.assertEqual(current.entries[0].total_fail, 4)
        self.assertEqual(current.entries[0].consecutive_failures, 2)
        self.assertEqual(current.entries[0].last_failure_status, 429)
        self.assertIs(current._current, current.entries[0])
        self.assertEqual(current._sticky_until, 300)

    def test_live_replacement_refreshes_effective_sort(self):
        previous = KeyPool([])
        previous.entries = [
            KeyEntry("same", "same", sort="0.10", group_id="g", effective_sort="0.09"),
        ]
        previous.finalize_entries()
        pools = {"https://upstream.test": previous}

        replacement = KeyPool([])
        replacement.entries = [
            KeyEntry("same", "same", sort="0.10", group_id="g", effective_sort="0.02"),
        ]
        replacement.finalize_entries()
        replace_key_pool("https://upstream.test", replacement, pools)

        # 有效倍率来自大厅快照，热更新必须跟着刷新，否则排序会一直用旧值。
        self.assertEqual(pools["https://upstream.test"].entries[0].effective_sort, "0.02")

    def test_inflight_failure_after_replacement_updates_the_live_pool(self):
        previous = KeyPool([("same", "old")])
        request_view = previous.for_request("model", "responses")
        inflight_entry = request_view.pick()
        pools = {"https://upstream.test": previous}

        replace_key_pool(
            "https://upstream.test", KeyPool([("same", "new")]), pools,
        )
        request_view.mark_cooldown(
            inflight_entry, 60, failure_kind="rate_limit", status=429,
        )

        live_entry = pools["https://upstream.test"].entries[0]
        self.assertIs(live_entry, inflight_entry)
        self.assertEqual(live_entry.label, "new")
        self.assertEqual(live_entry.last_failure_status, 429)
        self.assertGreater(live_entry.cooldown_until, 0)

    def test_dropped_entry_is_retired_and_mark_updates_are_skipped(self):
        # Regression: when replace_key_pool drops a key, in-flight callers may
        # still hold a stale reference and call mark_success/mark_cooldown/
        # record_ttft. Retired entries must be skipped to avoid misleading the
        # scheduler with state for a key that no longer exists.
        previous = KeyPool([("keep", "keep"), ("drop", "drop")])
        drop_entry = previous.entries[1]
        drop_entry.cooldown_until = 0.0
        pools = {"https://upstream.test": previous}

        replace_key_pool("https://upstream.test", KeyPool([("keep", "keep")]), pools)

        self.assertTrue(drop_entry._retired)
        # mark_success / mark_cooldown / record_ttft should be no-ops
        previous.mark_success(drop_entry)
        self.assertEqual(drop_entry.cooldown_until, 0.0)
        previous.mark_cooldown(drop_entry, 60, failure_kind="rate_limit", status=429)
        self.assertEqual(drop_entry.cooldown_until, 0.0)
        self.assertEqual(drop_entry.last_failure_status, None)
        previous.record_ttft(drop_entry, 1.5)
        self.assertIsNone(drop_entry.ttft_ewma)

        # The retained entry is NOT retired and updates still apply
        keep_entry = pools["https://upstream.test"].entries[0]
        self.assertFalse(getattr(keep_entry, "_retired", False))
        previous.mark_cooldown(keep_entry, 30, status=503)
        self.assertGreater(keep_entry.cooldown_until, 0)

    def test_sort_orders_entries_numerically_and_formats_log_id(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("high", "high", sort="0.2"),
            KeyEntry("equal-first", "equal-first", sort="0.03"),
            KeyEntry("low", "low", sort="0.02"),
            KeyEntry("equal-second", "equal-second", sort="0.03"),
            KeyEntry("legacy", "legacy"),
        ]

        pool.finalize_entries()

        self.assertEqual([entry.key_id for entry in pool.entries], [
            "low|0.02", "equal-first|0.03", "equal-second|0.03", "high|0.2", "legacy",
        ])
        self.assertEqual([entry.legacy_key_id for entry in pool.entries], [
            "low", "equal-first", "equal-second", "high", "legacy",
        ])

    def test_auth_failures_are_not_recorded_as_available_keys(self):
        self.assertFalse(_key_available_for_status(401))
        self.assertFalse(_key_available_for_status(403))
        self.assertTrue(_key_available_for_status(400))
        self.assertTrue(_key_available_for_status(200))

    def test_failure_statuses_use_separate_cooldown_bases(self):
        config = SimpleNamespace(key_cooldown=10, key_cooldown_5xx=30, key_cooldown_429=60,
                                 key_cooldown_auth=1800)

        self.assertEqual(_key_failure_policy(config, 503), ("upstream", 30))
        self.assertEqual(_key_failure_policy(config, 429), ("rate_limit", 60))
        self.assertEqual(_key_failure_policy(config, 401), ("auth", 1800))
        self.assertEqual(_key_failure_policy(config, 403), ("auth", 1800))
        self.assertEqual(_key_failure_policy(config, 0), ("transport", 30))
        self.assertEqual(_select_key_failure_status([503, 429, 401]), 401)
        self.assertEqual(_select_key_failure_status([503, 429]), 429)
        self.assertEqual(_select_key_failure_status([0, 503]), 503)
        self.assertEqual(_select_key_failure_status([0]), 0)

    def test_more_severe_inflight_failure_upgrades_circuit_metadata(self):
        pool = KeyPool([("key", "key")])
        entry = pool.entries[0]
        config = SimpleNamespace(key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
                                 key_cooldown_auth=1800, key_cooldown_max=3600,
                                 key_cooldown_backoff=True)

        with patch("retry_proxy.key_pool.time.time", return_value=100):
            _mark_key_failure(pool, entry, config, 503)
        with patch("retry_proxy.key_pool.time.time", return_value=101):
            _mark_key_failure(pool, entry, config, 401)

        self.assertEqual(entry.cooldown_until, 1901)
        self.assertEqual(entry.consecutive_failures, 1)
        self.assertEqual(entry.last_failure_kind, "auth")
        self.assertEqual(entry.last_failure_status, 401)

        pool.mark_success(entry)
        with patch("retry_proxy.key_pool.time.time", return_value=2000):
            _mark_key_failure(pool, entry, config, 429, ra_wait=3600)
        with patch("retry_proxy.key_pool.time.time", return_value=2001):
            _mark_key_failure(pool, entry, config, 403)

        self.assertEqual(entry.cooldown_until, 5600)
        self.assertEqual(entry.last_failure_kind, "auth")
        self.assertEqual(entry.last_failure_status, 403)

    def test_repeated_failures_back_off_and_success_resets_state(self):
        pool = KeyPool([("key", "key")])
        entry = pool.entries[0]
        config = SimpleNamespace(key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
                                 key_cooldown_auth=1800, key_cooldown_max=100,
                                 key_cooldown_backoff=True)

        with patch("retry_proxy.key_pool.time.time", return_value=100):
            _mark_key_failure(pool, entry, config, 503)
        self.assertEqual(entry.cooldown_until, 130)
        self.assertEqual(entry.consecutive_failures, 1)

        with patch("retry_proxy.key_pool.time.time", return_value=140):
            _mark_key_failure(pool, entry, config, 503)
        self.assertEqual(entry.cooldown_until, 200)
        self.assertEqual(entry.consecutive_failures, 2)

        with patch("retry_proxy.key_pool.time.time", return_value=210):
            _mark_key_failure(pool, entry, config, 503)
        self.assertEqual(entry.cooldown_until, 310)
        self.assertEqual(entry.consecutive_failures, 3)
        self.assertEqual(entry.last_cooldown_s, 100)

        pool.mark_success(entry)
        self.assertEqual(entry.cooldown_until, 0)
        self.assertEqual(entry.consecutive_failures, 0)

        with patch("retry_proxy.key_pool.time.time", return_value=400):
            _mark_key_failure(pool, entry, config, 429, ra_wait=150)
        self.assertEqual(entry.cooldown_until, 550)
        self.assertEqual(entry.consecutive_failures, 1)
        self.assertEqual(entry.last_failure_kind, "rate_limit")

    def test_duplicate_labels_get_unique_non_secret_ids(self):
        pool = KeyPool([("sk-secret-one", "shared"), ("sk-secret-two", "shared")])

        ids = [entry.key_id for entry in pool.entries]
        self.assertEqual(len(set(ids)), 2)
        self.assertTrue(all(key_id.startswith("shared#") for key_id in ids))
        self.assertTrue(all("secret" not in key_id for key_id in ids))

    def test_duplicate_raw_keys_are_removed(self):
        pool = KeyPool([("same-key", "first"), ("same-key", "second")])

        self.assertEqual(len(pool.entries), 1)
        self.assertEqual(pool.entries[0].label, "first")

    def test_sticky_window_renews_until_idle_timeout(self):
        pool = KeyPool([("cheap", "cheap"), ("expensive", "expensive")])
        pool._current = pool.entries[1]
        pool._sticky_until = 100
        fake_settings = SimpleNamespace(key_sticky=120)

        with patch("retry_proxy.key_pool.settings", fake_settings):
            with patch("retry_proxy.key_pool.time.time", return_value=50):
                self.assertEqual(pool.pick().key_id, "expensive")
                self.assertEqual(pool._sticky_until, 170)
            with patch("retry_proxy.key_pool.time.time", return_value=160):
                self.assertEqual(pool.pick().key_id, "expensive")
                self.assertEqual(pool._sticky_until, 280)
            with patch("retry_proxy.key_pool.time.time", return_value=281):
                self.assertEqual(pool.pick().key_id, "cheap")
                self.assertEqual(pool._sticky_until, 280)
                pool.mark_success(pool.entries[0])
                self.assertEqual(pool._sticky_until, 401)

    def test_model_and_path_rules_create_isolated_pools(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("normal-1", "normal-1"),
            KeyEntry("normal-2", "normal-2"),
            KeyEntry("image-1", "image-1", models=("gpt-image-*",), paths=("images/*",)),
            KeyEntry("image-2", "image-2", models=("gpt-image-*",), paths=("images/*",)),
        ]

        normal = pool.for_request("gpt-text", "chat/completions")
        image_by_model = pool.for_request("gpt-image-1", "responses")
        image_by_path = pool.for_request("", "/images/generations")

        self.assertEqual([entry.key_id for entry in normal.entries], ["normal-1", "normal-2"])
        self.assertEqual([entry.key_id for entry in image_by_model.entries], ["image-1", "image-2"])
        self.assertIsNot(image_by_model, image_by_path)
        self.assertIsNot(normal, image_by_model)

        image_by_model._current = image_by_model.entries[1]
        image_by_model._sticky_until = 999
        self.assertIsNone(normal._current)
        self.assertIsNone(image_by_path._current)

    def test_specific_pool_never_falls_back_to_default_entries(self):
        pool = KeyPool([])
        normal = KeyEntry("normal", "normal")
        image = KeyEntry("image", "image", models=("gpt-image-*",))
        pool.entries = [normal, image]
        image.cooldown_until = 999
        scoped = pool.for_request("gpt-image-1", "responses")
        with patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertEqual(scoped.pick().key_id, "image")

    def test_capabilities_filter_before_manual_rules(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("openai", "openai", routing_capabilities={
                "platform": "openai", "endpoint_families": ["chat"],
            }),
            KeyEntry("anthropic", "anthropic", models=("gpt-*",),
                     routing_capabilities={
                         "platform": "anthropic", "endpoint_families": ["messages"],
                     }),
        ]

        selected = pool.for_request("gpt-4o", "v1/chat/completions", "chat")

        self.assertEqual([entry.key_id for entry in selected.entries], ["openai"])

    def test_capability_pool_does_not_fall_back_when_no_route_matches(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("anthropic", "anthropic", routing_capabilities={
            "platform": "anthropic", "endpoint_families": ["messages"],
        })]

        self.assertIsNone(pool.for_request("gpt-4o", "v1/responses", "responses"))

    def test_model_scope_and_patterns_are_hard_constraints(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("gemini", "gemini", routing_capabilities={
            "platform": "gemini", "endpoint_families": ["gemini"],
            "model_patterns": ["gemini-2.*"], "model_scopes": ["gemini_text"],
        })]

        self.assertIsNotNone(pool.for_request(
            "gemini-2.5-pro", "v1beta/models/gemini-2.5-pro:generateContent",
            "gemini", "gemini_text",
        ))
        self.assertIsNone(pool.for_request(
            "gemini-1.5-pro", "v1beta/models/gemini-1.5-pro:generateContent",
            "gemini", "gemini_text",
        ))

    def test_known_empty_model_list_rejects_modeled_requests(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("free", "free", routing_capabilities={
            "platform": "openai", "endpoint_families": ["chat"],
            "model_patterns": [], "model_list_known": True,
        })]

        self.assertIsNone(pool.for_request(
            "gpt-5.4", "v1/chat/completions", "chat",
        ))
        self.assertIsNotNone(pool.for_request(
            "", "v1/chat/completions", "chat",
        ))

    def test_model_only_capabilities_do_not_restrict_unknown_endpoint_permissions(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("newapi", "newapi", routing_capabilities={
            "model_patterns": ["gpt-5.4", "gpt-image-1"],
            "model_list_known": True,
        })]

        self.assertIsNotNone(pool.for_request(
            "gpt-5.4", "v1/chat/completions", "chat",
        ))
        self.assertIsNotNone(pool.for_request(
            "gpt-5.4", "v1/responses", "responses",
        ))
        self.assertIsNotNone(pool.for_request(
            "gpt-image-1", "v1/images/generations", "images",
        ))
        self.assertIsNone(pool.for_request(
            "unsupported", "v1/chat/completions", "chat",
        ))

    def test_group_model_lists_keep_paid_fallback(self):
        pool = KeyPool([])
        free = KeyEntry("free", "free", sort="0", routing_capabilities={
            "platform": "openai", "endpoint_families": ["chat"],
            "model_patterns": ["gpt-5.4-mini"], "model_list_known": True,
        })
        paid = KeyEntry("paid", "paid", sort="1", routing_capabilities={
            "platform": "openai", "endpoint_families": ["chat"],
            "model_patterns": ["gpt-5.4-mini", "gpt-5.4"], "model_list_known": True,
        })
        pool.entries = [free, paid]

        mini = pool.for_request("gpt-5.4-mini", "v1/chat/completions", "chat")
        full = pool.for_request("gpt-5.4", "v1/chat/completions", "chat")

        self.assertEqual([entry.key_id for entry in mini.entries], ["free|0", "paid|1"])
        self.assertEqual([entry.key_id for entry in full.entries], ["paid|1"])
        free.cooldown_until = 999
        with patch("retry_proxy.key_pool.time.time", return_value=100):
            self.assertEqual(mini.pick().key_id, "paid|1")

    def test_rejected_model_skips_only_the_rejected_group(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("free", "free", sort="0", routing_capabilities={
                "platform": "openai", "endpoint_families": ["chat"],
                "model_patterns": ["gpt-5.4"], "model_list_known": True,
                "rejected_models": ["gpt-5.4"],
            }),
            KeyEntry("paid", "paid", sort="1", routing_capabilities={
                "platform": "openai", "endpoint_families": ["chat"],
                "model_patterns": ["gpt-5.4"], "model_list_known": True,
            }),
        ]
        pool.finalize_entries()

        selected = pool.for_request("GPT-5.4", "v1/chat/completions", "chat")

        self.assertEqual([entry.key for entry in selected.entries], ["paid"])

    def test_endpoint_scoped_rejection_does_not_block_other_protocols(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("multi", "multi", routing_capabilities={
            "platform": "antigravity",
            "endpoint_families": ["chat", "messages"],
            "model_patterns": ["claude-3-7-sonnet"],
            "model_list_known": True,
            "rejected_model_routes": {"chat": ["claude-3-7-sonnet"]},
        })]
        pool.finalize_entries()

        chat = pool.for_request(
            "claude-3-7-sonnet", "v1/chat/completions", "chat", "claude",
        )
        messages = pool.for_request(
            "claude-3-7-sonnet", "v1/messages", "messages", "claude",
        )

        self.assertIsNone(chat)
        self.assertEqual([entry.key for entry in messages.entries], ["multi"])

    def test_realtime_rejection_blocks_the_realtime_route(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("multi", "multi", routing_capabilities={
            "platform": "openai",
            "endpoint_families": ["chat", "realtime"],
            "model_patterns": ["realtime-preview"],
            "model_list_known": True,
            "rejected_model_routes": {"realtime": ["realtime-preview"]},
        })]
        pool.finalize_entries()

        realtime = pool.for_request(
            "realtime-preview", "v1/realtime/sessions", "realtime", "",
        )
        chat = pool.for_request(
            "realtime-preview", "v1/chat/completions", "chat", "",
        )

        self.assertIsNone(realtime)
        self.assertEqual([entry.key for entry in chat.entries], ["multi"])

    def test_image_models_require_image_generation_permission(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("text-only", "text-only", routing_capabilities={
                "platform": "openai", "endpoint_families": ["responses"],
                "model_patterns": ["gpt-image-1"], "model_list_known": True,
                "image_generation": False,
            }),
            KeyEntry("image-enabled", "image-enabled", routing_capabilities={
                "platform": "openai", "endpoint_families": ["responses"],
                "model_patterns": ["gpt-image-1"], "model_list_known": True,
                "image_generation": True,
            }),
        ]
        pool.finalize_entries()

        selected = pool.for_request("gpt-image-1", "v1/responses", "responses")

        self.assertEqual([entry.key for entry in selected.entries], ["image-enabled"])

    def test_pool_without_capabilities_preserves_legacy_default(self):
        pool = KeyPool([("legacy", "legacy")])

        selected = pool.for_request("claude-3", "v1/messages", "messages", "claude")

        self.assertEqual([entry.key_id for entry in selected.entries], ["legacy"])


class RequestClassificationTests(unittest.TestCase):
    def test_explicit_model_rejection_errors_are_recognized(self):
        self.assertTrue(is_model_rejection_response(404, json.dumps({
            "error": {"type": "invalid_request_error", "code": "model_not_found",
                      "message": "The model does not exist"},
        }).encode()))
        self.assertTrue(is_model_rejection_response(400, json.dumps({
            "error": {"message": "Unsupported model: gpt-example"},
        }).encode()))
        self.assertTrue(is_model_rejection_response(403, json.dumps({
            "error": {"code": "model_disabled",
                      "message": "Model luna is not enabled for this group"},
        }).encode()))
        self.assertTrue(is_model_rejection_response(403, json.dumps({
            "message": "当前分组已禁用模型 luna",
        }).encode()))

    def test_generic_request_errors_are_not_model_rejections(self):
        cases = [
            (404, {"error": {"type": "not_found_error", "message": "Route not found"}}),
            (400, {"error": {"type": "invalid_request_error",
                              "message": "max_tokens must be positive"}}),
            (403, {"error": {"code": "permission_denied",
                              "message": "Invalid API key"}}),
        ]
        for status, payload in cases:
            with self.subTest(status=status, payload=payload):
                self.assertFalse(is_model_rejection_response(
                    status, json.dumps(payload).encode(),
                ))

    def test_endpoint_families(self):
        cases = {
            "v1/chat/completions": "chat",
            "responses": "responses",
            "v1/messages": "messages",
            "v1/images/generations": "images",
            "v1/embeddings": "embeddings",
            "v1/audio/transcriptions": "audio",
            "v1/realtime/sessions": "realtime",
            "v1beta/models/gemini-2.5-pro:generateContent": "gemini",
            "v1/models": "",
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(classify_endpoint(path), expected)

    def test_model_comes_from_body_or_gemini_path(self):
        self.assertEqual(parse_request_model(b'{"model":"gpt-4o"}', "responses"), "gpt-4o")
        self.assertEqual(parse_request_model(
            b"", "v1beta/models/gemini-2.5-pro%2Btest:streamGenerateContent",
        ), "gemini-2.5-pro+test")

    def test_model_scope(self):
        self.assertEqual(classify_model_scope("claude-3-7-sonnet"), "claude")
        self.assertEqual(classify_model_scope("gemini-2.5-pro"), "gemini_text")
        self.assertEqual(classify_model_scope("gemini-2.5-image-preview"), "gemini_image")

    def test_per_entry_authentication_can_use_vendor_header(self):
        entry = KeyEntry("secret", auth={"header": "x-api-key", "scheme": ""})
        headers = headers_with_key(
            {"authorization": "Bearer client", "x-api-key": "old"},
            entry.key, entry.auth_header, entry.auth_scheme,
        )

        self.assertNotIn("authorization", {key.lower() for key in headers})
        self.assertEqual(headers["x-api-key"], "secret")

    def test_pool_key_injection_drops_the_client_api_key_header(self):
        headers = headers_with_key(
            {"authorization": "Bearer client", "x-api-key": "proxy-credential"},
            "pool-key", "authorization", "Bearer",
        )

        self.assertEqual(headers["authorization"], "Bearer pool-key")
        # 代理凭据不是上游凭据，注入号池 Key 时不能把它一起发给上游
        self.assertNotIn("x-api-key", {key.lower() for key in headers})


class KeyPoolCooldownWaitTests(unittest.IsolatedAsyncioTestCase):
    def test_pool_requests_always_use_serial_hedge_mode(self):
        config = SimpleNamespace(hedge_mode="stagger")
        proxy = RetryProxy(config=config, client=object())

        self.assertEqual(proxy.hedge_mode_for(None), "stagger")
        self.assertEqual(proxy.hedge_mode_for(KeyPool([("key", "key")])), "off")

    async def test_failed_recovery_probe_returns_to_anchor_without_scanning_other_cheap_groups(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("cheap-1", "cheap-1", sort="0.02", group_id="cheap-1"),
            KeyEntry("cheap-2", "cheap-2", sort="0.03", group_id="cheap-2"),
            KeyEntry("anchor", "anchor", sort="0.10", group_id="anchor"),
        ]
        pool.finalize_entries()
        pool.strategy = "balanced"
        pool._balanced_group = "anchor"
        pool._current = pool.entries[2]
        pool._next_probe_at = 0
        config = SimpleNamespace(
            hedge_mode="off", max_retries=5, retry_interval=0,
            retry_interval_429=5, retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600,
            key_cooldown_backoff=True, key_pool_wait_timeout=120,
        )
        responses = [
            httpx.Response(503, request=httpx.Request("POST", "https://upstream.test")),
            httpx.Response(200, request=httpx.Request("POST", "https://upstream.test")),
        ]
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(side_effect=responses)

        result = await proxy.request(
            "POST", "https://upstream.test", {}, b'{}',
            "v1/chat", "test", "model", pool,
        )

        self.assertEqual(result.total_sent, 2)
        self.assertEqual(
            [attempt["key_id"] for attempt in result.key_attempts],
            ["cheap-1|0.02", "anchor|0.10"],
        )
        self.assertEqual(result.response.status_code, 200)

    async def test_pick_waits_instead_of_bypassing_an_open_circuit(self):
        pool = KeyPool([("key", "key")])
        entry = pool.entries[0]
        entry.cooldown_until = 130

        def finish_cooldown(_seconds):
            entry.cooldown_until = 0

        with patch("retry_proxy.key_pool.time.time", return_value=100), \
                patch("retry_proxy.retry.time.time", return_value=100), \
                patch("retry_proxy.retry.asyncio.sleep", new_callable=AsyncMock,
                      side_effect=finish_cooldown) as sleep:
            selected = await _pick_key(pool)

        self.assertIs(selected, entry)
        sleep.assert_awaited_once_with(30)

    async def test_pick_timeout_does_not_wait_for_a_long_cooldown(self):
        pool = KeyPool([("key", "key")])
        pool.entries[0].cooldown_until = 130

        with patch("retry_proxy.key_pool.time.time", return_value=100), \
                patch("retry_proxy.retry.time.time", return_value=100), \
                patch("retry_proxy.retry.time.monotonic", side_effect=[100, 100]), \
                patch("retry_proxy.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaises(KeyPoolWaitTimeout):
                await _pick_key(pool, wait_timeout=0.5)

        sleep.assert_awaited_once_with(0.5)

    async def test_proxy_turns_key_wait_timeout_into_a_failed_result(self):
        config = SimpleNamespace(hedge_mode="off", max_retries=2, key_pool_wait_timeout=0.5)
        proxy = RetryProxy(config=config, client=object())

        with patch("retry_proxy.retry._pick_key", new_callable=AsyncMock,
                   side_effect=KeyPoolWaitTimeout(30, 0.5)):
            result = await proxy.request(
                "POST", "https://upstream.test/responses", {}, b'{}',
                "responses", "test", "model", KeyPool([("key", "key")]),
            )

        self.assertIsNone(result.response)
        self.assertEqual(result.total_sent, 0)
        self.assertIn("wait limit 0.5s", result.failure_reason)

    async def test_retry_cooldown_wait_is_also_bounded(self):
        pool = KeyPool([("key", "key")])
        config = SimpleNamespace(
            hedge_mode="off", max_retries=60, retry_interval=1,
            retry_interval_429=5, retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600,
            key_cooldown_backoff=True, key_pool_wait_timeout=0.5,
        )
        response = httpx.Response(
            503, json={"error": {"message": "temporarily unavailable"}},
            request=httpx.Request("POST", "https://upstream.test/responses"),
        )
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(return_value=response)

        with patch("retry_proxy.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
            result = await proxy.request(
                "POST", "https://upstream.test/responses", {}, b'{}',
                "responses", "test", "model", pool,
            )

        self.assertIsNone(result.response)
        self.assertEqual(result.total_sent, 1)
        self.assertIn("wait limit 0.5s", result.failure_reason)
        sleep.assert_awaited_once_with(0.5)

    async def test_global_race_mode_still_uses_serial_pool_circuit(self):
        pool = KeyPool([("key", "key"), ("backup", "backup")])
        config = SimpleNamespace(
            hedge_mode="race", max_concurrent=1, max_retries=1,
            retry_interval=1, retry_interval_429=5,
            retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600, key_cooldown_backoff=True,
        )
        response = httpx.Response(
            503, json={"error": {"message": "temporarily unavailable"}},
            request=httpx.Request("POST", "https://upstream.test"),
        )
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(return_value=response)

        with patch("retry_proxy.retry.asyncio.sleep", new_callable=AsyncMock):
            result = await proxy.request("POST", "https://upstream.test", {}, b"{}",
                                         "v1/chat", "test", "model", pool)

        self.assertIsNone(result.response)
        self.assertEqual(proxy._send.await_count, 1)
        self.assertTrue(pool.entries[0].cooldown_until > 0)
        self.assertEqual(pool.entries[0].last_failure_status, 503)

    async def test_auth_failure_returns_immediately_when_scoped_pool_is_exhausted(self):
        pool = KeyPool([("key", "image")])
        config = SimpleNamespace(
            hedge_mode="off", max_retries=60, retry_interval=1,
            retry_interval_429=5, retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600, key_cooldown_backoff=True,
        )
        response = httpx.Response(
            403, json={"error": {"message": "image option is not allowed"}},
            request=httpx.Request("POST", "https://upstream.test/images/generations"),
        )
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(return_value=response)

        with patch("retry_proxy.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
            result = await proxy.request(
                "POST", "https://upstream.test/images/generations", {},
                b'{"model":"gpt-image-2"}', "images/generations", "test", "gpt-image-2", pool,
            )

        self.assertIs(result.response, response)
        self.assertEqual(result.last_status, 403)
        self.assertEqual(result.total_sent, 1)
        self.assertEqual(pool.entries[0].last_failure_status, 403)
        sleep.assert_not_awaited()

    async def test_model_disabled_403_switches_group_without_cooling_key(self):
        pool = KeyPool([])
        pool.entries = [
            KeyEntry("luna-off", "luna-off", group_id="off", sort="0.01"),
            KeyEntry("luna-on", "luna-on", group_id="on", sort="0.02"),
        ]
        pool.finalize_entries()
        config = SimpleNamespace(
            hedge_mode="off", max_retries=3, retry_interval=0,
            retry_interval_429=5, retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600,
            key_cooldown_backoff=True,
        )
        responses = [
            httpx.Response(
                403, json={"error": {
                    "code": "model_disabled",
                    "message": "Model luna is not enabled for this group",
                }},
                request=httpx.Request("POST", "https://upstream.test"),
            ),
            httpx.Response(
                200, json={"choices": []},
                request=httpx.Request("POST", "https://upstream.test"),
            ),
        ]
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(side_effect=responses)

        result = await proxy.request(
            "POST", "https://upstream.test", {}, b'{"model":"luna"}',
            "v1/chat/completions", "test", "luna", pool,
        )

        self.assertEqual(result.response.status_code, 200)
        self.assertEqual(result.model_rejections, ["off"])
        self.assertEqual(result.model_rejection_routes, [("off", "chat")])
        self.assertEqual(result.key_attempts[0]["available"], None)
        self.assertEqual(result.key_attempts[1]["available"], True)
        self.assertEqual(pool.entries[0].cooldown_until, 0)
        self.assertEqual(pool.entries[0].last_failure_status, None)

    async def test_realtime_model_rejection_keeps_realtime_route_family(self):
        pool = KeyPool([])
        pool.entries = [KeyEntry("realtime-off", "realtime-off", group_id="off")]
        pool.finalize_entries()
        config = SimpleNamespace(
            hedge_mode="off", max_retries=1, retry_interval=0,
            retry_interval_429=5, retry_backoff=False, retry_backoff_max=60,
            retry_backoff_429=True, retry_backoff_max_429=60,
            key_cooldown=30, key_cooldown_5xx=30, key_cooldown_429=60,
            key_cooldown_auth=1800, key_cooldown_max=3600,
            key_cooldown_backoff=True,
        )
        response = httpx.Response(
            403, json={"error": {
                "code": "model_disabled",
                "message": "Model realtime-preview is not enabled for this group",
            }},
            request=httpx.Request("POST", "https://upstream.test"),
        )
        proxy = RetryProxy(config=config, client=object())
        proxy._send = AsyncMock(return_value=response)

        result = await proxy.request(
            "POST", "https://upstream.test", {},
            b'{"model":"realtime-preview"}', "v1/realtime/sessions",
            "test", "realtime-preview", pool,
        )

        self.assertIs(result.response, response)
        self.assertEqual(result.model_rejection_routes, [("off", "realtime")])

    def test_session_routes_lru_eviction(self):
        pool = KeyPool([("key1", "k1"), ("key2", "k2")])
        with patch("retry_proxy.key_pool._SESSION_ROUTE_LIMIT", 3):
            pool._session_route("sess-1")
            pool._session_route("sess-2")
            pool._session_route("sess-3")
            self.assertEqual(list(pool._session_routes.keys()), ["sess-1", "sess-2", "sess-3"])

            # Accessing sess-1 moves it to the end (MRU)
            pool._session_route("sess-1")
            self.assertEqual(list(pool._session_routes.keys()), ["sess-2", "sess-3", "sess-1"])

            # Adding a 4th session triggers LRU eviction of sess-2
            pool._session_route("sess-4")
            self.assertEqual(list(pool._session_routes.keys()), ["sess-3", "sess-1", "sess-4"])

    async def test_concurrent_session_and_failover_routing(self):
        pool = KeyPool([("key1", "k1"), ("key2", "k2"), ("key3", "k3")])
        pool.session_affinity = True

        async def worker(session_id: str):
            for _ in range(50):
                entry = pool.pick(session_id=session_id)
                self.assertIsNotNone(entry)
                await asyncio.sleep(0.001)

        tasks = [asyncio.create_task(worker(f"session-{i % 5}")) for i in range(20)]
        await asyncio.gather(*tasks)

        self.assertEqual(len(pool._session_routes), 5)
        for i in range(5):
            sess_key = f"session-{i}"
            self.assertIn(sess_key, pool._session_routes)
            route = pool._session_routes[sess_key]
            self.assertIn("current", route)
            self.assertIn("sticky_until", route)
            self.assertIn("last_used", route)
            self.assertGreater(route["last_used"], 0.0)


class ImageGroupRoutingTests(unittest.TestCase):
    def test_image_group_view_is_cost_first_and_isolated_from_text(self):
        def image_caps():
            return {
                "platform": "openai", "endpoint_families": ["images"],
                "image_generation": True, "image_group": True,
                "model_patterns": ["gpt-image-*"], "model_list_known": True,
            }

        entries = [
            KeyEntry("img-expensive", "img-expensive", sort="0.05",
                     group_id="g-expensive", routing_capabilities=image_caps(),
                     effective_sort="0.05"),
            KeyEntry("text-cheap", "text-cheap", sort="0.01", group_id="g-text",
                     routing_capabilities={
                         "platform": "openai", "endpoint_families": ["chat"],
                         "model_patterns": ["gpt-*"], "model_list_known": True,
                     }),
            KeyEntry("img-cheap", "img-cheap", sort="0.02", group_id="g-cheap",
                     routing_capabilities=image_caps(), effective_sort="0.02"),
        ]
        pool = KeyPool([])
        pool.entries = entries
        pool.finalize_entries()
        pool.strategy = "balanced"

        with patch("retry_proxy.key_pool.settings.key_sticky", 0):
            image_view = pool.for_request(
                "gpt-image-2", "v1/images/generations", "images",
            )
            self.assertEqual(image_view.strategy, "cost")
            self.assertEqual(
                {e.group_id for e in image_view.entries},
                {"g-cheap", "g-expensive"},
            )
            self.assertEqual(image_view.pick().key, "img-cheap")
            self.assertEqual(
                image_view.pick(exclude_keys={"img-cheap"}).key,
                "img-expensive",
            )

            # 未显式传 model 的图片请求也能使用图片分组
            no_model_view = pool.for_request("", "v1/images/generations", "images")
            self.assertEqual(no_model_view.strategy, "cost")
            self.assertEqual(no_model_view.pick().key, "img-cheap")

            # 文本请求永远不会选中图片分组，且保持原调度策略
            chat_view = pool.for_request("gpt-5.4", "v1/chat/completions", "chat")
            self.assertEqual(chat_view.strategy, "balanced")
            self.assertEqual(chat_view.pick().key, "text-cheap")

            # 普通文本模型即使走 images 路径也不会落到图片分组
            self.assertIsNone(pool.for_request(
                "gpt-5.4", "v1/images/generations", "images",
            ))

    def test_image_size_tier_parsing(self):
        from retry_proxy.model_capabilities import parse_image_size_tier

        cases = {
            "1024x1024": "1k", "1536x1024": "1k", "1024x1536": "1k",
            "2048x2048": "2k", "2560x1440": "2k",
            "4096x4096": "4k", "3840x2160": "4k",
            "1K": "1k", " 2k ": "2k", "4k": "4k",
            "auto": "", "": "", "bad": "", "0x1024": "",
        }
        for size, expected in cases.items():
            with self.subTest(size=size):
                self.assertEqual(
                    parse_image_size_tier(json.dumps({"size": size})), expected,
                )
        self.assertEqual(parse_image_size_tier(b"{}"), "")
        self.assertEqual(parse_image_size_tier(b"not-json"), "")

    def test_image_group_view_sorts_by_requested_size_price(self):
        def make_entry(key, group_id, prices, default_sort):
            return KeyEntry(
                key, key, sort="1", group_id=group_id,
                effective_sort=str(default_sort),
                routing_capabilities={
                    "platform": "openai", "endpoint_families": ["images"],
                    "image_generation": True, "image_group": True,
                    "image_prices": prices,
                    "model_patterns": ["gpt-image-*"], "model_list_known": True,
                },
            )

        entries = [
            # 1K 最便宜，但 2K/4K 明显贵
            make_entry("a-1k-cheap", "g-a",
                       {"1k": 0.01, "2k": 0.1, "4k": 0.2}, 0.01),
            # 1K 贵一点，但 2K/4K 最便宜
            make_entry("b-2k-cheap", "g-b",
                       {"1k": 0.04, "2k": 0.02, "4k": 0.03}, 0.04),
            # 无分尺寸报价（如 Image2原生）回退名义倍率 1.0
            make_entry("c-no-price", "g-c", {}, 1.0),
        ]
        pool = KeyPool([])
        pool.entries = entries
        pool.finalize_entries()
        pool.strategy = "balanced"

        with patch("retry_proxy.key_pool.settings.key_sticky", 0):
            v1k = pool.for_request(
                "gpt-image-2", "v1/images/generations", "images",
                image_size_tier="1k",
            )
            v2k = pool.for_request(
                "gpt-image-2", "v1/images/generations", "images",
                image_size_tier="2k",
            )
            v4k = pool.for_request(
                "gpt-image-2", "v1/images/generations", "images",
                image_size_tier="4k",
            )
            default_v = pool.for_request(
                "gpt-image-2", "v1/images/generations", "images",
            )

            self.assertIsNot(v1k, v2k)
            self.assertIs(default_v, v1k)
            self.assertEqual(v1k.pick().key, "a-1k-cheap")
            self.assertEqual(v2k.pick().key, "b-2k-cheap")
            self.assertEqual(v4k.pick().key, "b-2k-cheap")
            # 切换尺寸后互不污染视图顺序
            self.assertEqual(v1k.pick().key, "a-1k-cheap")
            self.assertEqual(v1k.strategy, "cost")


if __name__ == "__main__":
    unittest.main()
