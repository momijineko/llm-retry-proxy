import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from starlette.requests import Request

from retry_proxy import protocol
from retry_proxy.api import create_handlers
from retry_proxy.key_pool import KeyEntry, KeyPool


def _sse(events):
    return b"".join(
        b"event: " + kind.encode() + b"\ndata: "
        + json.dumps(payload).encode() + b"\n\n"
        for kind, payload in events
    )


def _claude_sse(text="Hello", tool_name=None, custom=False):
    events = [
        ("message_start", {"type": "message_start", "message": {
            "id": "msg_1", "type": "message", "role": "assistant",
            "model": "claude-sonnet-5-5", "content": [],
            "usage": {"input_tokens": 10, "cache_read_input_tokens": 4,
                      "output_tokens": 1},
        }}),
        ("content_block_start", {"type": "content_block_start", "index": 0,
                                 "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"type": "content_block_delta", "index": 0,
                                 "delta": {"type": "text_delta", "text": text}}),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
    ]
    if tool_name:
        events.extend([
            ("content_block_start", {"type": "content_block_start", "index": 1,
                                     "content_block": {"type": "tool_use",
                                                       "id": "toolu_1",
                                                       "name": tool_name,
                                                       "input": {}}}),
            ("content_block_delta", {"type": "content_block_delta", "index": 1,
                                     "delta": {
                                         "type": "input_json_delta",
                                         "partial_json": (
                                             '{"input": "patch"}' if custom
                                             else '{"command": ["ls"]}'
                                         ),
                                     }}),
            ("content_block_stop", {"type": "content_block_stop", "index": 1}),
        ])
    events.extend([
        ("message_delta", {"type": "message_delta",
                           "delta": {"stop_reason": "tool_use" if tool_name
                                     else "end_turn"},
                           "usage": {"output_tokens": 15}}),
        ("message_stop", {"type": "message_stop"}),
    ])
    return _sse(events)


def _anthropic_pool():
    entry = KeyEntry("pool-key", "pool-key", group_id="claude-group",
                     routing_capabilities={
                         "platform": "anthropic",
                         "endpoint_families": ["messages"],
                         "model_patterns": ["claude-*"],
                         "model_list_known": True,
                     })
    pool = KeyPool([])
    pool.entries = [entry]
    pool.finalize_entries()
    return pool, entry


def _result(response, entry):
    return SimpleNamespace(
        response=response, winner_attempt=1, total_sent=1,
        last_status=response.status_code, retry_codes=[], first_ok=True,
        key_id=entry.key_id, key_attempts=[], started_at=time.time(),
        key_entry=entry, response_started_mono=time.monotonic(),
    )


def _request(path="/aihub/v1/responses", body=b"{}"):
    return Request({
        "type": "http", "method": "POST", "path": path,
        "headers": [(b"content-type", b"application/json")],
        "query_string": b"", "server": ("test", 80), "client": ("127.0.0.1", 1),
    }, receive=AsyncMock(return_value={
        "type": "http.request", "body": body, "more_body": False,
    }))


CONFIG = SimpleNamespace(
    proxy_api_key="", dlp_mode="off", dlp_max_body_bytes=1024,
    image_upstream_user_agent="", image_upstream_originator="",
)
CLAUDE_BODY = json.dumps({
    "model": "claude-sonnet-5-5", "stream": False,
    "instructions": "You are Codex.",
    "input": [{"type": "message", "role": "user",
               "content": [{"type": "input_text", "text": "hi"}]}],
}).encode()


class RequestConversionTests(unittest.TestCase):
    def test_responses_request_becomes_messages_request(self):
        converted, info = protocol.convert_request(CLAUDE_BODY)
        payload = json.loads(converted)

        self.assertEqual(payload["model"], "claude-sonnet-5-5")
        self.assertEqual(payload["system"], "You are Codex.")
        self.assertEqual(payload["messages"], [
            {"role": "user", "content": [{"type": "text", "text": "hi"}]},
        ])
        self.assertNotIn("input", payload)
        self.assertEqual(info["custom_tools"], ())
        self.assertNotIn("stream", payload)

    def test_tool_round_trip_keeps_call_ids_and_custom_tools(self):
        body = json.dumps({
            "model": "claude-sonnet-5-5",
            "input": [
                {"type": "message", "role": "user", "content": "go"},
                {"type": "function_call", "name": "shell", "call_id": "call_1",
                 "arguments": '{"command": ["ls"]}'},
                {"type": "function_call_output", "call_id": "call_1",
                 "output": "a.txt"},
            ],
            "tools": [
                {"type": "function", "name": "shell",
                 "parameters": {"type": "object"}},
                {"type": "custom", "name": "apply_patch", "description": "patch"},
            ],
            "tool_choice": "required",
        }).encode()
        converted, info = protocol.convert_request(body)
        payload = json.loads(converted)

        self.assertEqual(info["custom_tools"], ("apply_patch",))
        self.assertEqual(payload["messages"][1]["content"], [{
            "type": "tool_use", "id": "call_1", "name": "shell",
            "input": {"command": ["ls"]},
        }])
        self.assertEqual(payload["messages"][2]["content"], [{
            "type": "tool_result", "tool_use_id": "call_1", "content": "a.txt",
        }])
        self.assertEqual([tool["name"] for tool in payload["tools"]],
                         ["shell", "apply_patch"])
        self.assertEqual(payload["tool_choice"], {"type": "any"})

    def test_stateful_or_structured_requests_are_not_converted(self):
        for extra in ({"previous_response_id": "resp_1"},
                      {"text": {"format": {"type": "json_schema"}}}):
            body = json.dumps({"model": "claude-sonnet-5-5", "input": "hi",
                               **extra}).encode()
            with self.subTest(extra=extra):
                self.assertIsNone(protocol.convert_request(body))

    def test_messages_url_rewrites_only_responses_paths(self):
        self.assertEqual(
            protocol.messages_url("https://aihub.top/v1/responses?beta=1"),
            "https://aihub.top/v1/messages?beta=1",
        )
        self.assertEqual(protocol.messages_url("https://aihub.top/v1/chat"), "")


class ResponseConversionTests(unittest.TestCase):
    def test_json_response_is_rewritten_with_usage_and_tools(self):
        body = json.dumps({
            "id": "msg_1", "type": "message", "role": "assistant",
            "model": "claude-sonnet-5-5", "stop_reason": "tool_use",
            "content": [
                {"type": "text", "text": "hi"},
                {"type": "tool_use", "id": "toolu_9", "name": "shell",
                 "input": {"command": ["ls"]}},
            ],
            "usage": {"input_tokens": 12, "output_tokens": 7,
                      "cache_read_input_tokens": 3},
        }).encode()
        payload = json.loads(protocol.convert_response(body, "claude-sonnet-5-5"))

        self.assertEqual(payload["object"], "response")
        self.assertEqual(payload["status"], "completed")
        self.assertEqual(payload["output"][0]["content"][0]["text"], "hi")
        self.assertEqual(payload["output"][1]["type"], "function_call")
        self.assertEqual(payload["output"][1]["arguments"],
                         '{"command": ["ls"]}')
        # Anthropic 的 input_tokens 不含缓存命中部分，Responses 需要合计
        self.assertEqual(payload["usage"]["input_tokens"], 15)
        self.assertEqual(payload["usage"]["input_tokens_details"]["cached_tokens"], 3)
        self.assertEqual(payload["usage"]["total_tokens"], 22)

    def test_max_tokens_stop_reason_marks_response_incomplete(self):
        body = json.dumps({
            "type": "message", "content": [{"type": "text", "text": "hi"}],
            "stop_reason": "max_tokens", "usage": {},
        }).encode()
        payload = json.loads(protocol.convert_response(body, "claude-sonnet-5-5"))

        self.assertEqual(payload["status"], "incomplete")
        self.assertEqual(payload["incomplete_details"],
                         {"reason": "max_output_tokens"})

    def test_error_body_uses_responses_shape(self):
        body = json.dumps({"type": "error", "error": {
            "type": "authentication_error", "message": "bad key",
        }}).encode()
        payload = json.loads(protocol.convert_error_body(body))

        self.assertEqual(payload["error"]["message"], "bad key")
        self.assertEqual(payload["error"]["status_code"], 401)
        self.assertNotIn("type", payload)


class StreamTranslationTests(unittest.TestCase):
    def _translate(self, raw, custom_tools=()):
        translator = protocol.new_stream_translator("claude-sonnet-5-5", custom_tools)
        out = b""
        for index in range(0, len(raw), 37):
            out += translator.feed(raw[index:index + 37])
        out += translator.finish()
        return [
            json.loads(frame.split(b"data: ", 1)[1])
            for frame in out.split(b"\n\n") if frame.strip()
        ]

    def test_text_stream_emits_responses_events(self):
        events = self._translate(_claude_sse("Hello"))
        kinds = [event["type"] for event in events]

        self.assertEqual(kinds[:2], ["response.created", "response.in_progress"])
        self.assertIn("response.output_text.delta", kinds)
        self.assertEqual(kinds[-1], "response.completed")
        completed = events[-1]["response"]
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["output"][0]["content"][0]["text"], "Hello")
        # 10 未命中 + 4 缓存命中
        self.assertEqual(completed["usage"]["input_tokens"], 14)
        self.assertEqual(
            completed["usage"]["input_tokens_details"]["cached_tokens"], 4,
        )
        self.assertEqual(completed["usage"]["output_tokens"], 15)

    def test_function_tool_stream_emits_argument_deltas(self):
        events = self._translate(_claude_sse(tool_name="shell"))
        kinds = [event["type"] for event in events]

        self.assertIn("response.function_call_arguments.delta", kinds)
        done = next(event for event in events
                    if event["type"] == "response.function_call_arguments.done")
        self.assertEqual(done["arguments"], '{"command": ["ls"]}')
        item = next(event["item"] for event in events
                    if event["type"] == "response.output_item.done"
                    and event["item"]["type"] == "function_call")
        self.assertEqual(item["call_id"], "toolu_1")

    def test_custom_tool_stream_emits_custom_tool_call(self):
        events = self._translate(
            _claude_sse(tool_name="apply_patch", custom=True), ("apply_patch",),
        )

        item = next(event["item"] for event in events
                    if event["type"] == "response.output_item.done"
                    and event["item"]["type"] == "custom_tool_call")
        self.assertEqual(item["input"], "patch")

    def test_upstream_error_event_marks_stream_failed(self):
        raw = _sse([("error", {"type": "error", "error": {
            "type": "authentication_error", "message": "bad key",
        }})])
        events = self._translate(raw)

        error = next(event for event in events if event["type"] == "error")
        self.assertEqual(error["status_code"], 401)
        self.assertEqual(error["message"], "bad key")


class ProtocolConversionRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def _run(self, body, response, pool, entry, upstream="https://upstream.test"):
        service = SimpleNamespace(
            request=Mock(), hedge_mode_for=lambda request_pool: "off",
        )
        store = SimpleNamespace(write=AsyncMock())
        proxy = create_handlers(service, store)[-1]
        with patch("retry_proxy.api.settings", CONFIG), \
                patch("retry_proxy.config.settings", CONFIG), \
                patch("retry_proxy.api.KEY_POOLS", {upstream: pool}), \
                patch("retry_proxy.api.match_route",
                      return_value=(upstream, "test", "v1/responses")), \
                patch("retry_proxy.api._run_until_disconnect",
                      AsyncMock(return_value=_result(response, entry))):
            reply = await proxy("aihub/v1/responses", _request(body=body))
            payload = b"".join([chunk async for chunk in reply.body_iterator])
        return reply, payload, service

    async def test_claude_responses_request_is_translated_to_messages(self):
        pool, entry = _anthropic_pool()
        upstream_response = httpx.Response(
            200, json={"type": "message", "content": [{"type": "text", "text": "hi"}],
                       "stop_reason": "end_turn",
                       "usage": {"input_tokens": 3, "output_tokens": 2}},
            headers={"content-type": "application/json"},
            request=httpx.Request("POST", "https://upstream.test/v1/messages"),
        )

        reply, payload, service = await self._run(CLAUDE_BODY, upstream_response, pool, entry)

        self.assertEqual(reply.status_code, 200)
        converted_request = json.loads(service.request.call_args.args[3])
        self.assertIn("messages", converted_request)
        self.assertNotIn("input", converted_request)
        self.assertEqual(service.request.call_args.args[2]["anthropic-version"],
                         protocol.ANTHROPIC_VERSION)
        self.assertEqual(service.request.call_args.args[1],
                         "https://upstream.test/v1/messages")
        self.assertIsNotNone(service.request.call_args.args[7])
        converted_response = json.loads(payload)
        self.assertEqual(converted_response["object"], "response")
        self.assertEqual(converted_response["output"][0]["content"][0]["text"], "hi")

    async def test_streaming_claude_responses_request_emits_responses_events(self):
        pool, entry = _anthropic_pool()
        upstream_response = httpx.Response(
            200, content=_claude_sse("Hello"),
            headers={"content-type": "text/event-stream"},
            request=httpx.Request("POST", "https://upstream.test/v1/messages"),
        )
        body = json.dumps({
            "model": "claude-sonnet-5-5", "stream": True,
            "input": [{"type": "message", "role": "user", "content": "hi"}],
        }).encode()

        reply, payload, _ = await self._run(body, upstream_response, pool, entry)

        self.assertEqual(reply.status_code, 200)
        self.assertIn(b"event: response.output_text.delta", payload)
        self.assertIn(b"event: response.completed", payload)
        self.assertNotIn(b"event: content_block_delta", payload)

    async def test_native_responses_route_is_not_converted(self):
        entry = KeyEntry("gpt-key", "gpt-key", group_id="gpt-group",
                         routing_capabilities={
                             "platform": "openai",
                             "endpoint_families": ["responses"],
                             "model_patterns": ["gpt-*"],
                             "model_list_known": True,
                         })
        pool = KeyPool([])
        pool.entries = [entry]
        pool.finalize_entries()
        upstream_response = httpx.Response(
            200, json={"id": "resp_1", "object": "response", "output": []},
            headers={"content-type": "application/json"},
            request=httpx.Request("POST", "https://upstream.test/v1/responses"),
        )
        body = json.dumps({
            "model": "gpt-6", "input": "hi",
        }).encode()

        reply, _, service = await self._run(body, upstream_response, pool, entry)

        self.assertEqual(reply.status_code, 200)
        self.assertEqual(service.request.call_args.args[1],
                         "https://upstream.test/v1/responses")
        self.assertEqual(json.loads(service.request.call_args.args[3])["input"], "hi")

    async def test_untranslatable_responses_request_keeps_capability_error(self):
        pool, entry = _anthropic_pool()
        body = json.dumps({
            "model": "claude-sonnet-5-5", "input": "hi",
            "previous_response_id": "resp_1",
        }).encode()
        service = SimpleNamespace(request=Mock())
        proxy = create_handlers(service, SimpleNamespace(write=AsyncMock()))[-1]

        with patch("retry_proxy.api.settings", CONFIG), \
                patch("retry_proxy.config.settings", CONFIG), \
                patch("retry_proxy.api.KEY_POOLS", {"https://upstream.test": pool}), \
                patch("retry_proxy.api.match_route",
                      return_value=("https://upstream.test", "test", "v1/responses")):
            reply = await proxy("aihub/v1/responses", _request(body=body))

        self.assertEqual(reply.status_code, 403)
        self.assertIn(b"key_pool_no_compatible_route", reply.body)
        service.request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
