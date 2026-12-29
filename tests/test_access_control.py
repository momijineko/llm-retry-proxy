import ipaddress
import tempfile
import unittest
from unittest.mock import patch

from retry_proxy.access_control import (
    IPBlocklistMiddleware,
    ip_in_networks,
    parse_ip_networks,
    resolve_client_ip,
)


def _scope(client, headers=None, scope_type="http", path="/health"):
    scope = {
        "type": scope_type,
        "path": path,
        "client": (client, 1234),
        "headers": [
            (name.encode("latin-1"), value.encode("latin-1"))
            for name, value in (headers or {}).items()
        ],
    }
    if scope_type == "http":
        scope.update({"method": "GET", "query_string": b""})
    return scope


class IPNetworkTests(unittest.TestCase):
    def test_parses_addresses_and_cidr_ranges(self):
        networks = parse_ip_networks(
            "152.32.129.213, 198.51.100.0/24;2001:db8::/32", "IP_BLACKLIST",
        )

        self.assertEqual(len(networks), 3)
        self.assertTrue(ip_in_networks(
            ipaddress.ip_address("198.51.100.25"), networks,
        ))

    def test_rejects_invalid_network(self):
        with self.assertRaisesRegex(ValueError, "IP_BLACKLIST"):
            parse_ip_networks("not-an-ip", "IP_BLACKLIST")

    def test_direct_client_cannot_spoof_forwarded_ip(self):
        scope = _scope("152.32.129.213", {
            "x-forwarded-for": "203.0.113.10",
        })

        self.assertEqual(resolve_client_ip(scope), "152.32.129.213")

    def test_trusted_proxy_uses_first_untrusted_ip_from_right(self):
        trusted = parse_ip_networks("172.20.0.0/16,10.0.0.0/8", "TRUSTED_PROXY_IPS")
        scope = _scope("172.20.0.3", {
            "x-forwarded-for": "192.0.2.99, 203.0.113.7, 10.0.0.2",
        })

        self.assertEqual(resolve_client_ip(scope, trusted), "203.0.113.7")


class IPBlocklistMiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def test_blacklisted_http_request_is_rejected_before_application(self):
        called = False

        async def application(scope, receive, send):
            nonlocal called
            called = True

        middleware = IPBlocklistMiddleware(
            application,
            blacklist=parse_ip_networks("152.32.129.213", "IP_BLACKLIST"),
        )
        messages = []

        async def send(message):
            messages.append(message)

        await middleware(_scope("152.32.129.213"), None, send)

        self.assertFalse(called)
        self.assertEqual(messages[0]["status"], 403)

    async def test_static_blacklist_rejects_without_request_log(self):
        async def application(scope, receive, send):
            self.fail("blacklisted request reached application")

        middleware = IPBlocklistMiddleware(
            application,
            blacklist=parse_ip_networks("152.32.129.213", "IP_BLACKLIST"),
        )
        async def send(message):
            pass

        with patch("retry_proxy.access_control.logger.warning") as warning:
            await middleware(_scope("152.32.129.213"), None, send)

        warning.assert_not_called()

    async def test_allowed_request_reaches_application(self):
        called = False

        async def application(scope, receive, send):
            nonlocal called
            called = True

        middleware = IPBlocklistMiddleware(
            application,
            blacklist=parse_ip_networks("198.51.100.0/24", "IP_BLACKLIST"),
        )

        await middleware(_scope("203.0.113.7"), None, None)

        self.assertTrue(called)

    async def test_distinct_path_burst_creates_silent_dynamic_ban(self):
        calls = 0
        now = [1000.0]

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application,
            auto_ban_threshold=3,
            auto_ban_window=10,
            auto_ban_duration=100,
            clock=lambda: now[0],
        )

        async def send(message):
            pass

        with self.assertLogs("forward", level="WARNING") as records:
            for index in range(3):
                await middleware(
                    _scope("203.0.113.7", path=f"/scan/{index}"), None, send,
                )
            await middleware(_scope("203.0.113.7", path="/after-ban"), None, send)

        self.assertEqual(calls, 2)
        self.assertEqual(len(records.records), 1)
        self.assertNotIn("/scan/", records.records[0].getMessage())

    async def test_repeated_path_does_not_trigger_dynamic_ban(self):
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=3, auto_ban_window=10,
        )

        for _ in range(4):
            await middleware(_scope("203.0.113.8", path="/same"), None, None)

        self.assertEqual(calls, 4)

    async def test_permanent_dynamic_ban_survives_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            state_file = f"{directory}/ip_bans.json"
            async def application(scope, receive, send):
                self.fail("persisted dynamic ban reached application")

            first = IPBlocklistMiddleware(
                application, auto_ban_threshold=1, auto_ban_duration=0,
                state_file=state_file, clock=lambda: 1000.0,
            )
            async def first_send(message):
                pass

            await first(_scope("203.0.113.9", path="/scan"), None, first_send)

            second = IPBlocklistMiddleware(
                application, auto_ban_threshold=1, auto_ban_duration=0,
                state_file=state_file, clock=lambda: 999999999.0,
            )
            messages = []

            async def send(message):
                messages.append(message)

            await second(_scope("203.0.113.9", path="/other"), None, send)

            self.assertEqual(messages[0]["status"], 403)

    async def test_dynamic_ban_expires_and_writes_expiry_not_permanent(self):
        # 默认配置应写入到期时间而不是 0（永久），封禁结束后自动恢复访问。
        import json as jsonlib

        with tempfile.TemporaryDirectory() as directory:
            state_file = f"{directory}/ip_bans.json"
            calls = 0
            now = [1000.0]

            async def application(scope, receive, send):
                nonlocal calls
                calls += 1

            middleware = IPBlocklistMiddleware(
                application, auto_ban_threshold=1, auto_ban_duration=3600,
                state_file=state_file, clock=lambda: now[0],
            )

            async def send(message):
                pass

            await middleware(_scope("203.0.113.30", path="/.env"), None, send)
            with open(state_file, encoding="utf-8") as file:
                stored = jsonlib.load(file)
            self.assertEqual(stored["bans"]["203.0.113.30"], 4600.0)

            # 封禁期内被拦，不会进入应用层
            await middleware(_scope("203.0.113.30", path="/health"), None, send)
            self.assertEqual(calls, 0)

            now[0] = 4601.0
            await middleware(_scope("203.0.113.30", path="/health"), None, send)
            self.assertEqual(calls, 1)
            self.assertEqual(middleware.active_bans(now[0]), {})

    async def test_admin_unban_clears_ban_and_persists(self):
        import json as jsonlib

        with tempfile.TemporaryDirectory() as directory:
            state_file = f"{directory}/ip_bans.json"
            async def application(scope, receive, send):
                self.fail("banned request reached application")

            middleware = IPBlocklistMiddleware(
                application, auto_ban_threshold=1, auto_ban_duration=0,
                state_file=state_file, clock=lambda: 1000.0,
            )

            async def send(message):
                pass

            await middleware(_scope("203.0.113.31", path="/.env"), None, send)
            self.assertEqual(middleware.active_bans(1000.0), {"203.0.113.31": 0})

            self.assertEqual(middleware.unban(["203.0.113.31"]), ["203.0.113.31"])
            self.assertEqual(middleware.active_bans(1000.0), {})
            with open(state_file, encoding="utf-8") as file:
                self.assertEqual(jsonlib.load(file)["bans"], {})

            calls = 0

            async def allowed(scope, receive, send):
                nonlocal calls
                calls += 1

            middleware.app = allowed
            await middleware(_scope("203.0.113.31", path="/health"), None, send)
            self.assertEqual(calls, 1)

    async def test_positive_dynamic_ban_duration_expires(self):
        calls = 0
        now = [1000.0]

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=2, auto_ban_window=10,
            auto_ban_duration=10, clock=lambda: now[0],
        )

        async def send(message):
            pass

        await middleware(_scope("203.0.113.10", path="/one"), None, send)
        await middleware(_scope("203.0.113.10", path="/two"), None, send)
        now[0] = 1011.0
        await middleware(_scope("203.0.113.10", path="/three"), None, send)

        self.assertEqual(calls, 2)

    def test_scannable_path_normalization(self):
        # 同一 API 端点在不同上游前缀下共用一个计数键，前缀不应把计数放大
        for path in ("/aihub/v1/models", "/ocg/v1/models", "/od/models"):
            self.assertEqual(IPBlocklistMiddleware._counted_path(path), "models", path)
        # 尾段匹配必须按长度优先：chat/completions 不能归到 completions，
        # 否则不同进程/重启后同一路径会落到不同计数键。
        self.assertEqual(
            IPBlocklistMiddleware._counted_path("/aihub/v1/chat/completions"),
            "chat/completions",
        )
        self.assertEqual(
            IPBlocklistMiddleware._counted_path("/od/v1/completions"), "completions",
        )
        for path in ("/aihub/v1/sub2api/billing", "/any/v1/sub2api/billing"):
            self.assertEqual(
                IPBlocklistMiddleware._counted_path(path), "sub2api/billing", path,
            )
        # 真正像扫描的未知路径保持原样，仍然逐个累计
        for path in ("/.env", "/wp-admin/x.php", "/scan/1"):
            self.assertEqual(IPBlocklistMiddleware._counted_path(path), path.strip("/"))
        # 监控类端点去掉路由前缀与 api/vN 段，前缀数量不再放大计数
        for path in ("/aihub/api/status", "/ocg/api/status", "/any/api/status",
                     "/api/status", "/od/api/log/token", "/aihub/v1/usage",
                     "/od/api/usage/token/", "/api/usage/token/"):
            self.assertEqual(
                IPBlocklistMiddleware._counted_path(path),
                IPBlocklistMiddleware._PROBE_COUNT_KEY, path,
            )
        # 顶层版本段会先被剥离，尾段是已知端点时仍按端点计数
        self.assertEqual(IPBlocklistMiddleware._counted_path("/v1/usage"), "usage")
        # 正常页面与静态资源完全不计数
        for path in ("/health", "/stats", "/key-pools", "/admin/assets/admin_ui.js"):
            self.assertIsNone(IPBlocklistMiddleware._counted_path(path), path)

    def test_unknown_api_tail_is_collapsed_not_counted_per_path(self):
        # 客户端探测/拼错端点时（如 /od/v1/xxx），不同尾段曾各算一个计数键，
        # 10s 内凑够 20 个就把正常客户端误封一小时。带路由前缀或 vN/api 段
        # 的未知尾段现在统一归一为一个键，但已知端点仍各自计数。
        prefixes = ["/od", "/aihub", "/ocg"]
        for suffix in ("v1/engines", "v1/responses2", "v2/completions2", "api/unknown"):
            for prefix in prefixes:
                self.assertEqual(
                    IPBlocklistMiddleware._counted_path(f"{prefix}/{suffix}", prefixes),
                    IPBlocklistMiddleware._PROBE_COUNT_KEY, f"{prefix}/{suffix}",
                )
        # 多段路由前缀也要识别
        self.assertEqual(
            IPBlocklistMiddleware._counted_path("/team/od/v1/whatever", ["/team/od"]),
            IPBlocklistMiddleware._PROBE_COUNT_KEY,
        )
        # 已知端点不受归一影响
        self.assertEqual(
            IPBlocklistMiddleware._counted_path("/od/v1/models", prefixes), "models",
        )
        # 没有路由前缀、也不像 API 的根路径探测仍然逐个累计
        for path in ("/.env", "/wp-admin/x.php", "/scan/1"):
            self.assertNotEqual(
                IPBlocklistMiddleware._counted_path(path, prefixes),
                IPBlocklistMiddleware._PROBE_COUNT_KEY, path,
            )

    async def test_client_monitor_probe_across_upstreams_is_not_banned(self):
        # 号池客户端（如 CodexPlusPlus）会按前缀逐个探测监控端点，
        # ``/<前缀>/api/status``、``/<前缀>/v1/usage`` 等曾在 10s 内凑够
        # 20 个计数键，把正常客户端误判为 URL 扫描并封禁 1 小时。
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=20, auto_ban_window=10,
            auto_ban_duration=3600,
        )
        prefixes = ("agent", "aihub", "any", "ocg", "od")
        paths = ("v1/usage", "v1/sub2api/billing", "api/log/token",
                 "api/usage/token/", "api/status")

        for prefix in prefixes:
            for path in paths:
                await middleware(
                    _scope("203.0.113.23", path=f"/{prefix}/{path}"), None, None,
                )

        self.assertEqual(calls, len(prefixes) * len(paths))
        self.assertEqual(middleware.active_bans(), {})

    async def test_pool_probe_across_upstreams_is_not_banned(self):
        # 号池探测会在一两秒内依次访问多个前缀的 /v1/models 与 billing，
        # 旧实现会把它们当成 20 个不同路径并永久封禁正常客户端。
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=3, auto_ban_window=10,
        )
        prefixes = ("aihub", "ocg", "od", "any", "agent", "tr", "nim")

        for prefix in prefixes:
            await middleware(_scope("203.0.113.20", path=f"/{prefix}/v1/models"), None, None)
            await middleware(
                _scope("203.0.113.20", path=f"/{prefix}/v1/sub2api/billing"),
                None, None,
            )

        self.assertEqual(calls, len(prefixes) * 2)

    async def test_endpoint_probing_under_route_prefix_is_not_banned(self):
        # 2026-12-27 实例：客户端在 /od/v1/ 下探测了 20 个不同路径，10s 内
        # 被误判为 URL 扫描并封禁 3600s。路由前缀下的探测不应再触发封禁。
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=20, auto_ban_window=10,
            auto_ban_duration=3600,
            route_prefixes=lambda: ["/od", "/aihub", "/ocg"],
        )

        for index in range(30):
            await middleware(
                _scope("203.0.113.24", path=f"/od/v1/probe{index}"), None, None,
            )

        self.assertEqual(calls, 30)
        self.assertEqual(middleware.active_bans(), {})

    async def test_route_prefixes_callable_is_resolved_at_request_time(self):
        calls = 0
        prefixes = ["/od"]

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=3, auto_ban_window=10,
            route_prefixes=lambda: prefixes,
        )

        # 号池同步新建前缀后，其下的探测同样不应计入扫描计数
        prefixes.append("/nim")
        for index in range(5):
            await middleware(
                _scope("203.0.113.25", path=f"/nim/v1/probe{index}"), None, None,
            )

        self.assertEqual(calls, 5)
        self.assertEqual(middleware.active_bans(), {})

    async def test_scanner_paths_still_trigger_dynamic_ban(self):
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=3, auto_ban_window=10,
            auto_ban_duration=60,
        )

        async def send(message):
            pass

        for path in ("/.env", "/wp-admin/x.php", "/config.php"):
            await middleware(_scope("203.0.113.21", path=path), None, send)
        await middleware(_scope("203.0.113.21", path="/health"), None, send)

        self.assertEqual(calls, 2)

    async def test_pages_do_not_advance_scan_counter(self):
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=2, auto_ban_window=10,
        )

        for path in ("/", "/health", "/stats", "/logs", "/key-pools", "/settings"):
            await middleware(_scope("203.0.113.22", path=path), None, None)

        self.assertEqual(calls, 6)

    async def test_exempt_client_is_not_dynamically_banned(self):
        calls = 0

        async def application(scope, receive, send):
            nonlocal calls
            calls += 1

        middleware = IPBlocklistMiddleware(
            application, auto_ban_threshold=1,
            auto_ban_exempt=parse_ip_networks("192.0.2.0/24", "IP_AUTO_BAN_EXEMPT"),
        )

        await middleware(_scope("192.0.2.7", path="/scan"), None, None)

        self.assertEqual(calls, 1)

    async def test_blacklisted_forwarded_client_is_rejected_from_trusted_proxy(self):
        async def application(scope, receive, send):
            self.fail("blacklisted forwarded client reached application")

        middleware = IPBlocklistMiddleware(
            application,
            blacklist=parse_ip_networks("152.32.129.213", "IP_BLACKLIST"),
            trusted_proxies=parse_ip_networks("172.20.0.0/16", "TRUSTED_PROXY_IPS"),
        )
        messages = []

        async def send(message):
            messages.append(message)

        scope = _scope("172.20.0.3", {
            "x-forwarded-for": "152.32.129.213",
        })
        await middleware(scope, None, send)

        self.assertEqual(messages[0]["status"], 403)

    async def test_blacklisted_websocket_is_closed_before_accept(self):
        async def application(scope, receive, send):
            self.fail("blacklisted websocket reached application")

        middleware = IPBlocklistMiddleware(
            application,
            blacklist=parse_ip_networks("2001:db8::/32", "IP_BLACKLIST"),
        )
        messages = []

        async def send(message):
            messages.append(message)

        await middleware(_scope("2001:db8::42", scope_type="websocket"), None, send)

        self.assertEqual(messages, [{
            "type": "websocket.close", "code": 1008, "reason": "IP blocked",
        }])


if __name__ == "__main__":
    unittest.main()
