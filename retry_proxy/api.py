import asyncio
import json
import os
import re
import time
from datetime import datetime, timedelta
from urllib.parse import unquote

import httpx
from fastapi import HTTPException, Request
from fastapi.responses import Response, StreamingResponse

from .log_reader import load_async
from .access_control import resolve_client_ip
from .config import can_use_key_pool, log_capture, logger, settings
from .dlp import decode_inbound_body, inspect_json_body
from .routes import (ROUTES, build_proxy_url, is_excluded_path, is_proxy_api_path,
                     match_route, route_headers_for)
from .key_pool import KEY_POOLS
from .model_capabilities import (classify_endpoint_family, is_image_model_name,
                                 is_model_rejection_response,
                                 parse_image_size_tier)
from . import protocol
from .retry import (
    _mark_key_failure,
    _tag,
    filter_headers,
    parse_model,
    reset_client_ip,
    set_client_ip,
)
from .stats import _normalize_provider, _req_succeeded, _upstream_window_stats, compute_key_pool_stats, compute_stats
from .usage import UsageAccumulator

SKIP_REQUEST_HEADERS = {
    "host", "content-length", "transfer-encoding", "connection", "keep-alive",
    "proxy-authenticate", "proxy-authorization", "te", "trailers", "upgrade",
    "accept-encoding", "proxy-connection", "via",
}
SKIP_RESPONSE_HEADERS = {"content-length", "transfer-encoding", "connection", "keep-alive", "content-encoding"}

DOWNSTREAM_PROXY_REQUEST_HEADERS = {
    "cdn-loop",
    "forwarded",
    "remote-host",
    "true-client-ip",
    "x-client-ip",
    "x-original-forwarded-for",
    "x-real-ip",
}
DOWNSTREAM_PROXY_REQUEST_PREFIXES = ("cf-", "x-forwarded-")

# 携带代理凭据的请求在透传（目标上游无号池）时，这些头不会被发给上游
_PROXY_CREDENTIAL_HEADERS = frozenset(
    {"authorization", (settings.key_auth_header or "authorization").lower()}
)

_DIAGNOSTIC_VALUE_HEADERS = {
    "accept", "content-encoding", "content-type", "originator", "user-agent",
}
_DIAGNOSTIC_VALUE_LIMIT = 160

_GEMINI_MODEL_PATH = re.compile(
    r"(?:^|/)models/([^/:]+):(?:generatecontent|streamgeneratecontent|embedcontent|batchgeneratecontent)(?:/|$)",
    re.IGNORECASE,
)


def classify_endpoint(path):
    """Return a stable endpoint family for capability-aware key routing."""
    return classify_endpoint_family(path)


def is_model_list_path(path):
    """Return true only for the collection endpoint, not a model resource."""
    normalized = re.sub(
        r"^v\d+(?:beta\d*|alpha\d*)?/", "", str(path or "").strip("/"),
        flags=re.IGNORECASE,
    )
    return normalized.lower() == "models"


def parse_request_model(body, path=""):
    model = parse_model(body)
    if model:
        return model
    match = _GEMINI_MODEL_PATH.search((path or "").strip("/"))
    return unquote(match.group(1)) if match else ""


def parse_request_session_id(body):
    """Extract Codex thread affinity without trusting it for authorization."""
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        return ""
    if not isinstance(payload, dict):
        return ""
    metadata = payload.get("client_metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    for value in (
        metadata.get("thread_id"),
        metadata.get("session_id"),
        payload.get("prompt_cache_key"),
    ):
        value = str(value or "").strip()
        if value and len(value) <= 200 and all(ord(char) >= 0x20 for char in value):
            return value
    return ""


def classify_model_scope(model, endpoint_family=""):
    value = (model or "").strip().lower()
    if value.startswith("claude"):
        return "claude"
    if value.startswith("gemini"):
        if endpoint_family == "images" or is_image_model_name(value):
            return "gemini_image"
        return "gemini_text"
    return ""


def _sse_has_token(buffer):
    while b"\n\n" in buffer:
        event, buffer = buffer.split(b"\n\n", 1)
        data = b"\n".join(line[5:].strip() for line in event.splitlines()
                           if line.startswith(b"data:"))
        if not data or data == b"[DONE]":
            continue
        try:
            payload = json.loads(data)
        except (ValueError, TypeError):
            return True, buffer
        candidates = []
        known_stream_shape = False
        if isinstance(payload, dict):
            event_type = payload.get("type")
            known_stream_shape = (
                "choices" in payload or "delta" in payload
                or isinstance(event_type, str) and event_type.startswith((
                    "response.", "content_block_", "message_",
                ))
            )
            candidates.extend((payload.get("delta"), payload.get("text")))
            for choice in payload.get("choices") or []:
                if isinstance(choice, dict):
                    delta = choice.get("delta")
                    candidates.append(delta.get("content") if isinstance(delta, dict) else delta)
                    candidates.append(choice.get("text"))
            nested = payload.get("delta")
            if isinstance(nested, dict):
                candidates.extend((nested.get("text"), nested.get("content")))
        if any(isinstance(value, str) and value for value in candidates):
            return True, buffer
        if isinstance(payload, dict) and not known_stream_shape:
            return True, buffer
    return False, buffer


def _new_responses_stream_state():
    return {
        "terminal": "",
        "error": False,
        "error_status": None,
        "cache_usage": None,
        "buffer": b"",
        "output_items": {},
    }


def _response_output_item_key(payload):
    """返回 ``response.output_item.*`` 的 item 身份，其他事件返回 ``None``。"""
    if not isinstance(payload, dict):
        return None
    kind = payload.get("type")
    if kind not in ("response.output_item.added", "response.output_item.done"):
        return None
    item = payload.get("item")
    if not isinstance(item, dict):
        return None
    identity = item.get("id") or item.get("call_id")
    if not isinstance(identity, str) or not identity:
        return None
    return kind, identity


def _drop_duplicate_output_items(state, payload):
    """判断该帧是否为同一个 item 的重复 ``output_item.added``/``done``。

    部分上游会把同一次工具调用发两遍（网关重试，或 ``output_item.done`` 与
    ``response.completed.output`` 重复回显）；客户端据此会创建两个工具输入
    起点，报 ``Duplicate tool input start``。合规上游不会重复发送，因此这里
    只拦截异常帧，正常响应字节不变。
    """
    key = _response_output_item_key(payload)
    if key is None:
        return False
    kind, identity = key
    seen = state["output_items"].setdefault(kind, set())
    if identity in seen:
        return True
    seen.add(identity)
    return False


def _response_event_status(payload):
    candidates = []
    if isinstance(payload, dict):
        candidates.extend((payload.get("status_code"), payload.get("status")))
        error = payload.get("error")
        if isinstance(error, dict):
            candidates.extend((error.get("status_code"), error.get("status"), error.get("code")))
        response = payload.get("response")
        if isinstance(response, dict):
            nested_error = response.get("error")
            if isinstance(nested_error, dict):
                candidates.extend((nested_error.get("status_code"), nested_error.get("status"), nested_error.get("code")))
    for value in candidates:
        try:
            status = int(value)
        except (TypeError, ValueError):
            continue
        if 400 <= status <= 599:
            return status
    return None


def _response_cache_usage(payload):
    """Return (input_tokens, cached_tokens) only for explicit cache telemetry."""
    if not isinstance(payload, dict):
        return None
    response = payload.get("response")
    source = response if isinstance(response, dict) else payload
    usage = source.get("usage")
    if not isinstance(usage, dict):
        return None
    details = usage.get("input_tokens_details")
    if not isinstance(details, dict) or "cached_tokens" not in details:
        return None
    input_tokens = usage.get("input_tokens")
    cached_tokens = details.get("cached_tokens")
    if isinstance(input_tokens, bool) or isinstance(cached_tokens, bool):
        return None
    try:
        input_tokens = int(input_tokens)
        cached_tokens = int(cached_tokens)
    except (TypeError, ValueError):
        return None
    if input_tokens < 0 or cached_tokens < 0 or cached_tokens > input_tokens:
        return None
    return input_tokens, cached_tokens


def _consume_responses_sse(state, chunk, forward=None):
    """解析 Responses SSE 帧；传入 ``forward`` 时同步输出过滤后的字节。

    只有出现重复 ``output_item.added``/``done`` 时才会改变输出（丢帧），
    其余情况原样拼接上游字节，保证正常响应的字节与长度不变。
    """
    state["buffer"] = (state["buffer"] + chunk).replace(b"\r\n", b"\n")
    while b"\n\n" in state["buffer"]:
        frame, state["buffer"] = state["buffer"].split(b"\n\n", 1)
        event_name = ""
        data_lines = []
        for line in frame.splitlines():
            if line.startswith(b"event:"):
                event_name = line[6:].strip().decode("utf-8", errors="replace")
            elif line.startswith(b"data:"):
                data_lines.append(line[5:].strip())
        if not data_lines:
            if forward is not None:
                forward(frame + b"\n\n")
            continue
        data = b"\n".join(data_lines)
        if data == b"[DONE]":
            if forward is not None:
                forward(frame + b"\n\n")
            continue
        try:
            payload = json.loads(data)
        except (TypeError, ValueError, UnicodeDecodeError):
            payload = None
        if forward is not None:
            if isinstance(payload, dict) and _drop_duplicate_output_items(state, payload):
                continue
            forward(frame + b"\n\n")
        if not isinstance(payload, dict):
            continue
        event_type = payload.get("type") or event_name
        if event_type in ("response.completed", "response.incomplete"):
            state["terminal"] = event_type
            if event_type == "response.completed":
                state["cache_usage"] = _response_cache_usage(payload)
        elif event_type in ("error", "response.failed", "response.error") or (
            isinstance(payload.get("error"), dict)
        ):
            state["error"] = True
            state["error_status"] = state["error_status"] or _response_event_status(payload)
    if len(state["buffer"]) > 1_048_576:
        state["buffer"] = state["buffer"][-65_536:]


def _finish_responses_stream_state(state, content_type, saw_html=False, override=""):
    if "text/event-stream" not in (content_type or "").lower():
        return "invalid_content_type", (502 if saw_html else None), False
    if state["error"]:
        return "error", state["error_status"], False
    if state["terminal"] == "response.completed":
        return "completed", None, True
    if state["terminal"] == "response.incomplete":
        return "incomplete", None, True
    if override:
        return override, None, False
    return "missing_terminal", None, False


def _responses_stream_key_failure_status(stream_status, error_status):
    """Return only statuses that explicitly identify a credential-level failure."""
    if stream_status == "error" and error_status in (401, 403, 429):
        return error_status
    return None


def _is_streaming_json(body):
    try:
        return json.loads(body).get("stream") is True
    except (AttributeError, TypeError, ValueError):
        return False


async def _single_chunk(payload):
    if payload:
        yield payload


async def _translate_messages_stream(chunks, translator):
    """把 Messages SSE 字节流逐块翻译成 Responses SSE 字节流。"""
    async for chunk in chunks:
        translated = translator.feed(chunk)
        if translated:
            yield translated
    tail = translator.finish()
    if tail:
        yield tail


def _maybe_inject_stream_usage(body, endpoint_family):
    """Inject ``stream_options.include_usage`` for OpenAI Chat streaming requests
    when token statistics are enabled. Returns the (possibly rewritten) body.

    Only injects when the client did not set ``include_usage`` at all; an
    explicit ``false`` is respected so clients that opted out for response-size
    or privacy reasons keep their choice. Any sibling ``stream_options`` keys
    are preserved.
    """
    if not getattr(settings, "token_stats_inject_usage", False) or endpoint_family != "chat":
        return body
    if len(body) > 262144:
        # Skip overly large bodies: re-encoding them is wasteful and rare.
        return body
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return body
    if not isinstance(payload, dict) or payload.get("stream") is not True:
        return body
    stream_options = payload.get("stream_options")
    if isinstance(stream_options, dict) and "include_usage" in stream_options:
        # Client made an explicit choice (true or false); respect it.
        return body
    base = stream_options if isinstance(stream_options, dict) else {}
    merged = {**base, "include_usage": True}
    payload["stream_options"] = merged
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _inspectable_request_body(body, request_headers):
    """Return readable request JSON for diagnostics, without binary payloads."""
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, (dict, list)):
        return None
    content_type = str(request_headers.get("content-type", "")).lower()
    if "json" not in content_type:
        return None

    def strip_binary(value):
        if isinstance(value, list):
            return [strip_binary(item) for item in value]
        if not isinstance(value, dict):
            return value
        cleaned = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if lowered in {"image", "image_url", "audio", "file_data", "blob"}:
                cleaned[key] = "[omitted]"
            else:
                cleaned[key] = strip_binary(item)
        return cleaned

    return strip_binary(payload)


def outbound_request_headers(request_headers, path, model, config=settings, full_path=None):
    headers = {
        name: value
        for name, value in filter_headers(
            request_headers, SKIP_REQUEST_HEADERS,
        ).items()
        if name.lower() not in DOWNSTREAM_PROXY_REQUEST_HEADERS
        and not name.lower().startswith(DOWNSTREAM_PROXY_REQUEST_PREFIXES)
    }
    # httpx decodes response bodies before ``aiter_bytes`` yields them, and
    # the proxy consequently removes Content-Encoding downstream. Only offer
    # encodings supported by the installed httpx decoders so compressed SSE
    # bytes can never be forwarded as if they were plain UTF-8.
    headers["accept-encoding"] = "gzip, deflate"
    image_request = ("/images/" in f"/{(path or '').lower()}"
                     or (model or "").lower().startswith(("gpt-image-", "image")))
    if image_request and config.image_upstream_user_agent:
        headers["user-agent"] = config.image_upstream_user_agent
    if image_request and config.image_upstream_originator:
        headers["originator"] = config.image_upstream_originator
    # 路由级固定请求头：如 opencode Zen/Go 的 x-opencode-session（2026-09-06 起必需）
    for name, value in route_headers_for(full_path or path or "", config=config).items():
        headers[name] = value
    return headers


def _request_diagnostic(body, inbound_headers, outbound_headers, transport="http"):
    """Describe request shape without logging payload or credential values."""
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        payload = None

    details = [f"transport={transport}", f"body_bytes={len(body or b'')}"]
    if isinstance(payload, dict):
        fields = sorted(str(name) for name in payload)
        incoming = payload.get("input")
        tools = payload.get("tools")
        instructions = payload.get("instructions")
        client_metadata = payload.get("client_metadata")
        details.extend((
            "json=object",
            f"fields={','.join(fields)}",
            f"input_type={'array' if isinstance(incoming, list) else type(incoming).__name__}",
            f"input_items={len(incoming) if isinstance(incoming, list) else '-'}",
            f"tools={len(tools) if isinstance(tools, list) else '-'}",
            f"instructions_bytes={len(instructions.encode('utf-8')) if isinstance(instructions, str) else '-'}",
            "client_metadata_fields=" + (
                ",".join(sorted(str(name) for name in client_metadata))
                if isinstance(client_metadata, dict) else "-"
            ),
            f"previous_response_id={int(bool(payload.get('previous_response_id')))}",
            f"stream={payload.get('stream')!r}",
        ))
    else:
        details.append(f"json={type(payload).__name__ if payload is not None else 'invalid'}")

    inbound = {str(name).lower(): str(value) for name, value in inbound_headers.items()}
    outbound = {str(name).lower(): str(value) for name, value in outbound_headers.items()}
    details.extend((
        f"inbound_headers={','.join(sorted(inbound))}",
        f"outbound_headers={','.join(sorted(outbound))}",
    ))
    protocol_values = []
    for name in sorted(_DIAGNOSTIC_VALUE_HEADERS):
        if name not in outbound:
            continue
        value = " ".join(outbound[name].split())[:_DIAGNOSTIC_VALUE_LIMIT]
        protocol_values.append(f"{name}:{value}")
    beta = outbound.get("openai-beta", "")
    beta_names = sorted({
        item.strip().split("=", 1)[0].lower()
        for item in beta.split(",")
        if item.strip()
    })
    if beta_names:
        protocol_values.append(f"openai-beta:{','.join(beta_names)}")
    details.append(f"protocol_headers={';'.join(protocol_values) or '-'}")
    return " ".join(details)


async def _run_until_disconnect(request, awaitable):
    work = asyncio.create_task(awaitable)

    async def watch_disconnect():
        while True:
            message = await request.receive()
            if message.get("type") == "http.disconnect":
                return

    watcher = asyncio.create_task(watch_disconnect())
    try:
        done, _ = await asyncio.wait((work, watcher), return_when=asyncio.FIRST_COMPLETED)
        if work in done:
            return await work
        return None
    finally:
        for task in (work, watcher):
            if not task.done():
                task.cancel()
        await asyncio.gather(work, watcher, return_exceptions=True)


def _summary_view(summary):
    out = []
    for name, b in summary.items():
        measured = b["requests"] - b.get("cancelled", 0)
        out.append({"name": name, "requests": b["requests"], "retries": b["retries"],
                    "avg_retries": round(b["retries"] / b["requests"], 2) if b["requests"] else 0,
                    "availability_pct": round(b["succeeded"] / measured * 100, 2) if measured else 0,
                    "upstream_availability_pct": round(b.get("first_ok", 0) / measured * 100, 2) if measured else 0,
                    "cancelled": b.get("cancelled", 0),
                    "max_retries": b["max_retries"],
                    "prompt_tokens": b.get("prompt_tokens", 0),
                    "completion_tokens": b.get("completion_tokens", 0),
                    "total_tokens": b.get("total_tokens", 0),
                    "cached_tokens": b.get("cached_tokens", 0)})
    return sorted(out, key=lambda x: x["requests"], reverse=True)


def _cumulative(summary):
    total = summary["total_requests"]
    cancelled = summary.get("total_cancelled", 0)
    measured = total - cancelled
    return {"total_requests": total, "total_retries": summary["total_retries"],
            "avg_retries": round(summary["total_retries"] / total, 2) if total else 0,
            "availability_pct": round(summary["total_succeeded"] / measured * 100, 2) if measured else 0,
            "upstream_availability_pct": round(summary.get("total_first_ok", 0) / measured * 100, 2) if measured else 0,
            "succeeded": summary["total_succeeded"], "failed": summary["total_failed"],
            "cancelled": cancelled,
            "total_prompt_tokens": summary.get("total_prompt_tokens", 0),
            "total_completion_tokens": summary.get("total_completion_tokens", 0),
            "total_tokens": summary.get("total_tokens", 0),
            "total_cached_tokens": summary.get("total_cached_tokens", 0),
            "by_provider": _summary_view(summary["by_provider"]), "by_model": _summary_view({k: v for k, v in summary["by_model"].items() if not k.endswith("/(unknown)")}),
            "by_upstream_model": _summary_view(summary.get("by_upstream_model", {})),
            "by_key": _summary_view(summary.get("by_key", {})),
            "by_status": [{"status": k, "count": v} for k, v in sorted(summary["by_status"].items(), key=lambda x: -x[1])],
            "first_ts": summary.get("first_ts"), "last_ts": summary.get("last_ts")}


def _request_ip(request):
    return resolve_client_ip(
        request.scope, getattr(settings, "trusted_proxy_ips", ()),
    )


def _key_pool_secrets():
    return tuple(entry.key for pool in KEY_POOLS.values() for entry in pool.entries)


async def _read_request_body_limited(request, limit):
    """Read an ASGI request incrementally so chunked uploads obey the limit."""
    chunks = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


_SETTINGS_NAV_LINK_RE = re.compile(r"\s*<a href=\"/settings\">配置</a>")
_REQUESTS_NAV_LINK_RE = re.compile(r"\s*<a href=\"/requests\">请求排查</a>")

# 共享样式/脚本：页面通过固定 <link>/<script> 引用，服务端按需改写
_THEME_LINK_RE = re.compile(r"\s*<link rel=\"stylesheet\" href=\"/admin/assets/admin_theme\.css\">")
_UI_SCRIPT_RE = re.compile(r"\s*<script src=\"/admin/assets/admin_ui\.js\" defer></script>")


def _with_settings_nav(html: str) -> str:
    """Apply runtime-dependent entries to shared admin navigation."""
    if getattr(settings, "settings_page_enabled", False):
        return html
    return _SETTINGS_NAV_LINK_RE.sub("", html)


def _with_request_diagnostics_nav(html: str) -> str:
    if getattr(settings, "request_body_logging", False):
        return html
    return _REQUESTS_NAV_LINK_RE.sub("", html)


def _with_admin_assets(html: str) -> str:
    """移除共享资源引用（用于直接返回未装配的页面）。"""
    return _UI_SCRIPT_RE.sub("", _THEME_LINK_RE.sub("", html))


def _admin_page_html(html: str, *, settings_nav: bool = True, requests_nav: bool = True) -> str:
    """按运行配置裁剪各页共用的导航与可选入口。"""
    if settings_nav:
        html = _with_settings_nav(html)
    if requests_nav:
        html = _with_request_diagnostics_nav(html)
    return html


def create_handlers(service, store, pool_sync=None):
    analysis_gate = asyncio.Lock()
    async def health():
        return {"status": "ok"}

    async def stats_page():
        stats_path = getattr(settings, "stats_html_path", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "stats.html"))
        if os.path.exists(stats_path):
            with open(stats_path, encoding="utf-8") as f: return Response(_admin_page_html(f.read()), media_type="text/html; charset=utf-8")
        return Response("stats.html not found", status_code=404)

    async def _stats_api(range="today", model="", provider="", plan_start="", rate_mode=""):
        days = {"today": 1, "7d": 7, "30d": 30, "all": 0}.get(range, 1)
        analysis_limit = max(1, int(getattr(settings, "log_analysis_max_records", 50000)))
        history = await load_async(store, 0 if days <= 0 else 30, analysis_limit, include_body=False)
        detail_truncated = getattr(history, "truncated", False)
        def recent(days):
            cutoff = (datetime.now() - timedelta(days=days - 1)).strftime("%Y-%m-%d")
            return [record for record in history if record.get("ts", "")[:10] >= cutoff]
        records = history if days <= 0 else recent(days)
        window = recent(2)
        rate = recent(30)
        selected_models = {m.strip() for m in model.split(",") if m.strip()} if model else set()
        selected_providers = {p.strip() for p in provider.split(",") if p.strip()} if provider else set()
        available_providers = sorted({r.get("provider", "") for r in records if r.get("provider")})
        if selected_providers:
            records = [r for r in records if r.get("provider") in selected_providers]
        available_models = sorted({r.get("model", "") for r in records if r.get("model")})
        if selected_models:
            records = [r for r in records if r.get("model") in selected_models]
        if selected_providers:
            window = [r for r in window if r.get("provider") in selected_providers]
            rate = [r for r in rate if r.get("provider") in selected_providers]
        if selected_models:
            window = [r for r in window if r.get("model") in selected_models]
            rate = [r for r in rate if r.get("model") in selected_models]
        now = datetime.now(); ps_dt = None
        if plan_start:
            try: ps_dt = datetime.fromisoformat(plan_start)
            except (ValueError, TypeError): pass
        def count_since(cutoff):
            count = 0
            for record in rate:
                try:
                    if datetime.fromisoformat(record.get("ts", "")) >= cutoff and _req_succeeded(record): count += 1
                except (ValueError, TypeError): pass
            return count
        def sliding(): return count_since(now - timedelta(hours=5)), count_since(now - timedelta(days=7)), count_since(now - timedelta(days=30))
        if rate_mode == "platform" and ps_dt:
            whole_hour = now.replace(minute=0, second=0, microsecond=0)
            c5h = count_since(max(whole_hour - timedelta(hours=5), ps_dt))
            today_0800 = now.replace(hour=8, minute=0, second=0, microsecond=0)
            if now < today_0800: today_0800 -= timedelta(days=1)
            c_week = count_since(max(today_0800 - timedelta(days=7), ps_dt)); c_month = count_since(ps_dt)
        elif rate_mode == "fixed" and ps_dt:
            elapsed_days = max(0, (now - ps_dt).days); elapsed_5h = max(0, int((now - ps_dt).total_seconds() // 3600 // 5))
            c5h = count_since(ps_dt + timedelta(hours=elapsed_5h * 5)); c_week = count_since(ps_dt + timedelta(days=(elapsed_days // 7) * 7)); c_month = count_since(ps_dt + timedelta(days=(elapsed_days // 30) * 30))
        else: c5h, c_week, c_month = sliding()
        cfg = {"provider": settings.provider, "upstream_url": settings.upstream_url,
               "routes": [{"prefix": p or "/", "upstream": u, "provider": pv} for p, u, pv, _ in ROUTES],
               "retry_status_codes": sorted(settings.retry_status_codes), "retry_interval": settings.retry_interval,
               "retry_interval_429": settings.retry_interval_429, "retry_backoff": settings.retry_backoff,
               "retry_backoff_max": settings.retry_backoff_max, "retry_backoff_429": settings.retry_backoff_429,
               "retry_backoff_max_429": settings.retry_backoff_max_429, "max_retries": settings.max_retries, "timeout": settings.timeout}
        pool_configs = []
        for url, pool in KEY_POOLS.items():
            pool_provider = _normalize_provider(pool.provider or settings.provider)
            if not selected_providers or pool_provider in selected_providers:
                pool_configs.append({"id": url, "upstream": url, "provider": pool_provider,
                                     "keys": pool.status()})
        return {"detail": await asyncio.to_thread(compute_stats, records, range, cfg), "cumulative": _cumulative(store.summary), "range": range,
                "record_count": len(records), "analysis_truncated": detail_truncated,
                "statistics_source": "incremental_index" if getattr(store, "stats_index", None) is not None else "bounded_logs",
                "available_models": available_models,
                "available_providers": available_providers, "upstream_windows": _upstream_window_stats(window),
                "key_pools": await asyncio.to_thread(compute_key_pool_stats, records, pool_configs, health_records=window),
                "rate_counts": {"5h": c5h, "week": c_week, "month": c_month}}

    async def stats_api(range="today", model="", provider="", plan_start="", rate_mode=""):
        if analysis_gate.locked():
            raise HTTPException(503, "日志分析正在运行，请稍后重试")
        async with analysis_gate:
            return await _stats_api(range, model, provider, plan_start, rate_mode)

    async def logs_page():
        logs_path = getattr(settings, "logs_html_path", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs.html"))
        if os.path.exists(logs_path):
            with open(logs_path, encoding="utf-8") as f:
                return Response(_admin_page_html(f.read()), media_type="text/html; charset=utf-8")
        return Response("logs.html not found", status_code=404)

    async def logs_history(since: int = 0):
        return log_capture.history(since)

    async def logs_stream(request: Request, since: int = 0):
        async def event_gen():
            q = log_capture.subscribe()
            try:
                for entry in log_capture.history(since):
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        entry = await asyncio.wait_for(q.get(), timeout=15)
                        yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
            finally:
                log_capture.unsubscribe(q)
        return StreamingResponse(event_gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})

    async def admin_asset(name: str):
        """管理页共享的样式/脚本；只允许白名单文件名。"""
        assets = {
            "admin_theme.css": "text/css; charset=utf-8",
            "admin_ui.js": "application/javascript; charset=utf-8",
        }
        media_type = assets.get(name)
        if media_type is None:
            return Response("not found", status_code=404)
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), name)
        if not os.path.exists(path):
            return Response(f"{name} not found", status_code=404)
        with open(path, encoding="utf-8") as f:
            return Response(f.read(), media_type=media_type,
                            headers={"Cache-Control": "no-cache"})

    async def requests_page():
        if not getattr(settings, "request_body_logging", False):
            return Response("request diagnostics disabled", status_code=404)
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "requests.html")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                return Response(_admin_page_html(f.read(), requests_nav=False), media_type="text/html; charset=utf-8")
        return Response("requests.html not found", status_code=404)

    async def requests_api(range="today", limit=500):
        if not getattr(settings, "request_body_logging", False):
            return Response("request diagnostics disabled", status_code=404)
        days = {"today": 1, "7d": 7, "30d": 30, "all": 0}.get(range, 1)
        limit = max(1, min(int(limit), 2000))
        if analysis_gate.locked():
            raise HTTPException(503, "日志分析正在运行，请稍后重试")
        async with analysis_gate:
            records = await load_async(store, days, limit)
        truncated = getattr(records, "truncated", False)
        records = [record for record in records if record.get("request_body") is not None
                   or record.get("request_body_unavailable")]
        records = records[-limit:]
        records.reverse()
        return {"records": records, "range": range, "count": len(records), "truncated": truncated}

    async def proxy(path: str, request: Request):
        # 管理路由的拼写错误、子路径和错误方法不能落入通用上游代理。
        local_roots = {"admin", "stats", "logs", "requests", "settings",
                       "key-pools", "health", "docs", "redoc", "openapi.json"}
        local_path = path.strip("/").split("/", 1)[0].lower() in local_roots
        browser_page = request.method in ("GET", "HEAD") and (
            request.headers.get("sec-fetch-mode") == "navigate"
            or "text/html" in request.headers.get("accept", "").lower()
        )
        if local_path or browser_page:
            return Response('{"detail":"Not Found"}', status_code=404,
                            media_type="application/json")
        if is_excluded_path(path): return Response(status_code=404)
        client_ip = _request_ip(request)
        log_method = request.method
        upstream, provider, remaining = match_route(path)
        if not is_proxy_api_path(remaining):
            return Response('{"detail":"Not Found"}', status_code=404,
                            media_type="application/json")
        url = build_proxy_url(upstream, remaining)
        if request.url.query: url += f"?{request.url.query}"
        logger.debug(f"{_tag(log_method, path, provider, '', client_ip)} 收到下游请求")
        body = b""
        if request.method not in ("GET", "HEAD"):
            max_body = getattr(settings, "max_request_body", 64 * 1024 * 1024)
            declared = request.headers.get("content-length")
            if declared is not None:
                try:
                    if int(declared) > max_body:
                        return Response(
                            '{"error":{"type":"request_body_too_large",'
                            '"message":"Request body exceeds the maximum allowed size"}}',
                            status_code=413, media_type="application/json",
                        )
                except ValueError:
                    pass
            body = await _read_request_body_limited(request, max_body)
            if body is None:
                return Response(
                    '{"error":{"type":"request_body_too_large",'
                    '"message":"Request body exceeds the maximum allowed size"}}',
                    status_code=413, media_type="application/json",
                )
        body_encoding = ""
        if settings.dlp_mode in ("audit", "block", "redact"):
            if body:
                # 压缩请求体（gzip/deflate）先受限解压再检查，否则编码正文可整体绕过 DLP
                original_body = body
                body, body_encoding = decode_inbound_body(
                    body, request.headers.get("content-encoding", ""),
                    settings.dlp_max_body_bytes,
                )
                if body is None:
                    logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP解压请求体超限")
                    if settings.dlp_mode in ("block", "redact"):
                        return Response('{"error":{"type":"dlp_body_too_large","message":"Request body exceeds DLP inspection limit"}}', status_code=413, media_type="application/json")
                    # audit 模式：保持压缩原文透传，语义不变
                    body, body_encoding = original_body, ""
            if len(body) > settings.dlp_max_body_bytes:
                logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP请求体超限 bytes={len(body)}")
                if settings.dlp_mode in ("block", "redact"):
                    return Response('{"error":{"type":"dlp_body_too_large","message":"Request body exceeds DLP inspection limit"}}', status_code=413, media_type="application/json")
            else:
                dlp = await asyncio.to_thread(
                    inspect_json_body, body, settings.dlp_rules,
                    settings.dlp_exempt_start, settings.dlp_exempt_end,
                    settings.dlp_strip_exempt_markers, settings.dlp_mode,
                    settings.dlp_rule_file, None, settings.dlp_allow_exemptions,
                    settings.dlp_decode_depth, settings.dlp_decode_max_candidates,
                    settings.dlp_decode_max_bytes, _key_pool_secrets(),
                    settings.dlp_known_secret_min_length,
                )
                if dlp.uninspectable and settings.dlp_fail_closed and body:
                    logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP无法解析请求正文")
                    return Response(
                        '{"error":{"type":"dlp_uninspectable_body","message":"Request body cannot be inspected by DLP"}}',
                        status_code=422, media_type="application/json",
                    )
                if dlp.limit_exceeded:
                    logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP解码扫描超限")
                    if settings.dlp_mode in ("block", "redact"):
                        return Response(
                            '{"error":{"type":"dlp_decode_limit_exceeded","message":"Request body exceeds DLP decode inspection limits"}}',
                            status_code=413, media_type="application/json",
                        )
                if dlp.malformed_exemption:
                    logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP豁免标记不完整")
                    if settings.dlp_mode in ("block", "redact"):
                        return Response('{"error":{"type":"dlp_malformed_exemption","message":"Malformed DLP exemption markers"}}', status_code=422, media_type="application/json")
                else:
                    body = dlp.body
                if dlp.matched_rules:
                    rules = ",".join(dlp.matched_rules)
                    if dlp.blocked_rules:
                        logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP拦截 rules={','.join(dlp.blocked_rules)}")
                        payload = json.dumps({"error": {"type": "sensitive_data_blocked",
                                             "message": "Request blocked by sensitive data policy",
                                             "rules": list(dlp.blocked_rules)}}, ensure_ascii=False)
                        return Response(payload, status_code=422, media_type="application/json")
                    action = "脱敏" if dlp.redactions else "告警"
                    count = f" count={dlp.redactions}" if dlp.redactions else ""
                    logger.warning(f"{_tag(log_method, path, provider, '', client_ip)} DLP{action} rules={rules}{count}")
                if dlp.exemptions:
                    logger.info(f"{_tag(log_method, path, provider, '', client_ip)} DLP豁免 count={dlp.exemptions}")
        diagnostic_body = None
        if getattr(settings, "request_body_logging", False):
            diagnostic_body = _inspectable_request_body(body, request.headers)
        endpoint_family = classify_endpoint(remaining)
        model_name = parse_request_model(body, remaining)
        session_id = parse_request_session_id(body)
        model_scope = classify_model_scope(model_name, endpoint_family)
        outbound_headers = outbound_request_headers(request.headers, remaining, model_name, full_path=path)
        if body_encoding:
            # 已按明文解压转发，移除 Content-Encoding 避免上游二次解压
            outbound_headers = {
                name: value for name, value in outbound_headers.items()
                if name.lower() != "content-encoding"
            }
        if endpoint_family == "responses":
            request_logger = logger.debug
            request_logger(
                f"{_tag(log_method, path, provider, model_name, client_ip)} 请求摘要 "
                + _request_diagnostic(
                    body,
                    request.headers,
                    outbound_headers,
                    "http",
                )
            )
        base_pool = KEY_POOLS.get(upstream)
        pool_credential_ok = can_use_key_pool(request.headers)
        # 配置了代理号池凭据但目标上游没有号池时，拒绝请求，避免把代理凭据
        # 当作普通上游请求继续处理。
        if settings.proxy_api_key and pool_credential_ok and base_pool is None:
            return Response(
                '{"error":{"type":"key_pool_unavailable","message":"Key pool is unavailable for this upstream"}}',
                status_code=503, media_type="application/json",
            )
        pool_access = bool(base_pool and pool_credential_ok)
        model_list_request = bool(
            pool_access and request.method == "GET" and is_model_list_path(remaining)
        )
        capability_routing = bool(
            pool_access and endpoint_family and base_pool.has_routing_capabilities()
        )
        request_pool = base_pool.for_request(
            model_name, remaining, endpoint_family, model_scope,
            image_size_tier=(
                parse_image_size_tier(body) if endpoint_family == "images" else ""
            ),
        ) if pool_access and not model_list_request else base_pool if model_list_request else None
        # Claude 模型只出现在 anthropic（messages）分组里。客户端用 Responses
        # 协议请求时，先看有没有原生 responses 分组；没有再按 messages 分组
        # 选路并做协议翻译，避免直接 403。
        protocol_target = ""
        protocol_info = {}
        if (pool_access and endpoint_family == "responses" and request_pool is None
                and not model_list_request and model_name):
            converted = protocol.convert_request(body)
            converted_url = protocol.messages_url(url) if converted else ""
            if converted is not None and converted_url:
                converted_pool = base_pool.for_request(
                    model_name, remaining, "messages", model_scope,
                )
                if converted_pool is not None:
                    body, protocol_info = converted
                    request_pool = converted_pool
                    url = converted_url
                    protocol_target = "messages"
                    if not any(name.lower() == "anthropic-version"
                               for name in outbound_headers):
                        outbound_headers = {
                            **outbound_headers,
                            "anthropic-version": protocol.ANTHROPIC_VERSION,
                        }
        if pool_access and request_pool is None and not model_list_request:
            error_type = (
                "key_pool_no_compatible_route" if capability_routing else "key_pool_no_match"
            )
            message = (
                "No compatible key pool route for this endpoint and model"
                if capability_routing else "No key pool entry matches this request"
            )
            payload = json.dumps({"error": {
                "type": error_type,
                "message": message,
                "model": model_name,
                "endpoint_family": endpoint_family,
                "provider": provider,
                "upstream": upstream,
                "reason": "capability_mismatch" if capability_routing else "manual_rule_mismatch",
            }}, ensure_ascii=False)
            return Response(payload, status_code=403, media_type="application/json")
        key_pool = upstream if request_pool and not model_list_request else ""
        ip_token = set_client_ip(client_ip)
        try:
            if model_list_request:
                work = service.request_model_list(
                    request.method, url, outbound_headers, path, provider, base_pool,
                )
            else:
                body = _maybe_inject_stream_usage(body, endpoint_family)
                work = service.request(
                    request.method, url, outbound_headers,
                    body, path, provider, model_name, request_pool, session_id,
                    log_method="",
                )
            result = await _run_until_disconnect(
                request,
                work,
            )
        finally:
            reset_client_ip(ip_token)
        if result is None:
            return Response(status_code=499)
        response = result.response
        winner_attempt = result.winner_attempt
        total_sent = result.total_sent
        last_status = result.last_status
        retry_codes = result.retry_codes
        first_ok = result.first_ok
        key_id = result.key_id
        key_tag = f" [{key_id}]" if key_id else ""
        key_attempts = getattr(result, "key_attempts", None) or []
        learned_model_rejections = {
            str(group_id) for group_id in (
                getattr(result, "model_rejections", None) or []
            ) if group_id not in (None, "")
        }
        if pool_sync is not None and model_name:
            route_rejections = getattr(result, "model_rejection_routes", None) or []
            if route_rejections:
                for group_id, endpoint_family in route_rejections:
                    await pool_sync.mark_model_unsupported(
                        upstream, group_id, model_name, endpoint_family,
                    )
            else:
                for group_id in learned_model_rejections:
                    await pool_sync.mark_model_unsupported(upstream, group_id, model_name)
        start = result.started_at
        log_record = {"method": request.method, "path": "/" + path,
                      "provider": provider, "model": model_name,
                      "session_id": session_id,
                      "upstream_status": last_status, "attempts": total_sent,
                      "retries": max(total_sent - 1, 0), "retry_codes": retry_codes,
                      "mode": service.hedge_mode_for(request_pool), "first_ok": first_ok,
                      "key_id": key_id, "key_pool": key_pool, "key_attempts": key_attempts,
                      "client_ip": client_ip}
        if diagnostic_body is not None:
            log_record["request_body"] = diagnostic_body
        elif getattr(settings, "request_body_logging", False):
            log_record["request_body_unavailable"] = True

        async def write_log(final_status, succeeded, **extra):
            record = dict(log_record)
            record.update({"ts": datetime.now().isoformat(timespec="milliseconds"),
                           "final_status": final_status,
                           "duration_s": round(time.time() - start, 3),
                           "succeeded": succeeded})
            record.update(extra)
            await store.write(record)

        if response is None:
            await write_log(503, False)
            logger.error(
                f"{_tag(log_method, path, provider, model_name, client_ip)}"
                f"{key_tag} 放弃({total_sent}发) {time.time() - start:.1f}s"
            )
            reason = getattr(result, "failure_reason", "")
            message = reason or f"upstream overloaded after {total_sent} attempts"
            payload = json.dumps({"error": {"message": message, "type": "upstream_error", "code": "503"}}, ensure_ascii=False)
            return Response(payload, status_code=503, media_type="application/json", headers={"X-Forward-Attempts": str(total_sent)})
        headers = filter_headers(response.headers, SKIP_RESPONSE_HEADERS); headers["X-Forward-Attempts"] = str(winner_attempt)
        entry = getattr(result, "key_entry", None)
        responses_stream = (
            endpoint_family == "responses" and _is_streaming_json(body)
            and response.status_code < 400
        )
        conversion = protocol_target == "messages"
        converted_payload = None
        if conversion:
            # 上游只有 Messages 协议：错误体与 JSON 响应整体翻译，SSE 在
            # body_gen 里逐帧翻译。
            upstream_sse = "event-stream" in response.headers.get(
                "content-type", "",
            ).lower()
            if response.status_code >= 400 or not upstream_sse:
                try:
                    raw_body = await response.aread()
                except (httpx.HTTPError, httpx.TransportError):
                    raw_body = None
                if raw_body is not None:
                    converted_payload = (
                        protocol.convert_error_body(raw_body)
                        if response.status_code >= 400
                        else protocol.convert_response(raw_body, model_name)
                    )
                    headers["content-type"] = "application/json"
                    headers["content-length"] = str(len(converted_payload))
        if (pool_sync is not None and request_pool is not None and entry is not None
                and entry.group_id and model_name and 400 <= response.status_code < 500):
            try:
                error_body = await response.aread()
            except (httpx.HTTPError, httpx.TransportError):
                error_body = None
            if error_body is not None:
                if is_model_rejection_response(response.status_code, error_body):
                    if entry.group_id not in learned_model_rejections:
                        await pool_sync.mark_model_unsupported(
                            upstream, entry.group_id, model_name, endpoint_family,
                        )
                await response.aclose()
                await write_log(response.status_code, False)
                return Response(
                    protocol.convert_error_body(error_body) if conversion else error_body,
                    status_code=response.status_code, headers=headers,
                )
        # 流式响应禁用反向代理缓冲，否则 nginx/群晖反代会攒批 flush 导致远程访问"一顿一顿"
        if ("event-stream" in response.headers.get("content-type", "").lower()
                or response.headers.get("content-length") is None):
            headers["X-Accel-Buffering"] = "no"; headers["Cache-Control"] = "no-cache"
        async def body_gen():
            probe_buffer = b""
            ttft_recorded = False
            content_type = response.headers.get("content-type", "")
            is_sse = "event-stream" in content_type.lower()
            stream_state = _new_responses_stream_state()
            usage_acc = UsageAccumulator(endpoint_family, is_sse, content_type)
            bad_gateway_body = False
            stream_override = ""
            cache_body = bytearray() if endpoint_family == "responses" and not responses_stream else None
            log_written = False
            if converted_payload is not None:
                chunks = _single_chunk(converted_payload)
            elif conversion:
                chunks = _translate_messages_stream(
                    response.aiter_bytes(),
                    protocol.new_stream_translator(
                        model_name, protocol_info.get("custom_tools", ()),
                    ),
                )
            else:
                chunks = response.aiter_bytes()
            try:
                async for chunk in chunks:
                    if responses_stream and chunk:
                        # 解析的同时把帧转发出去：重复的 output_item.added/done
                        # 会被丢掉，避免客户端把同一次调用当成两个工具输入起点。
                        forwarded = []
                        _consume_responses_sse(
                            stream_state, chunk, forwarded.append,
                        )
                        if not is_sse:
                            lower = chunk[:8192].lower()
                            bad_gateway_body = bad_gateway_body or (
                                b"502" in lower and (
                                    b"bad gateway" in lower or b"<html" in lower
                                )
                            )
                        if not ttft_recorded and response.status_code < 400:
                            if is_sse:
                                probe_buffer += chunk.replace(b"\r\n", b"\n")
                                if len(probe_buffer) > 65536:
                                    probe_buffer = probe_buffer[-65536:]
                                found, probe_buffer = _sse_has_token(probe_buffer)
                            else:
                                found = True
                            if found:
                                ttft_recorded = True
                                sent_at = getattr(result, "response_started_mono", 0.0)
                                if (request_pool is not None and entry is not None
                                        and sent_at > 0):
                                    request_pool.record_ttft(
                                        entry, time.monotonic() - sent_at,
                                    )
                        for piece in forwarded:
                            usage_acc.feed_chunk(piece)
                            yield piece
                        continue
                    if cache_body is not None and chunk:
                        if len(cache_body) + len(chunk) <= 1_048_576:
                            cache_body.extend(chunk)
                        else:
                            cache_body = None
                    if not ttft_recorded and response.status_code < 400 and chunk:
                        if is_sse:
                            probe_buffer += chunk.replace(b"\r\n", b"\n")
                            if len(probe_buffer) > 65536:
                                probe_buffer = probe_buffer[-65536:]
                            found, probe_buffer = _sse_has_token(probe_buffer)
                        else:
                            found = True
                        if found:
                            ttft_recorded = True
                            sent_at = getattr(result, "response_started_mono", 0.0)
                            if request_pool is not None and entry is not None and sent_at > 0:
                                request_pool.record_ttft(entry, time.monotonic() - sent_at)
                    usage_acc.feed_chunk(chunk)
                    yield chunk
            except httpx.TransportError as e:
                stream_override = "transport_error"
                logger.warning(
                    f"{_tag(log_method, path, provider, model_name, client_ip)}"
                    f"{key_tag} 流式中断 #{winner_attempt} {e!r} "
                    f"总{time.time() - start:.2f}s"
                )
            except asyncio.CancelledError:
                stream_override = "cancelled"
                raise
            finally:
                try:
                    await response.aclose()
                finally:
                    usage = usage_acc.finalize()
                    usage_extra = {}
                    if usage is not None:
                        usage_extra = {"prompt_tokens": usage[0],
                                       "completion_tokens": usage[1],
                                       "total_tokens": usage[2],
                                       "cached_tokens": usage[3]}
                    # The model the upstream declared it served. Diagnostic only:
                    # the streamed body is never rewritten to match it.
                    if usage_acc.upstream_model:
                        usage_extra["upstream_model"] = usage_acc.upstream_model
                    if responses_stream:
                        stream_status, stream_error_status, succeeded = _finish_responses_stream_state(
                            stream_state, content_type, bad_gateway_body, stream_override,
                        )
                        if not succeeded and entry is not None:
                            key_failure_status = _responses_stream_key_failure_status(
                                stream_status, stream_error_status,
                            )
                            availability = False if key_failure_status is not None else None
                            for attempt in reversed(key_attempts):
                                if attempt.get("key_id") == entry.key_id:
                                    attempt["available"] = availability
                                    break
                            if key_failure_status is not None:
                                _mark_key_failure(
                                    request_pool, entry, settings,
                                    key_failure_status,
                                    session_id=session_id,
                                )
                        error_tag = f" 内嵌HTTP={stream_error_status}" if stream_error_status else ""
                        if succeeded:
                            if (request_pool is not None and entry is not None
                                    and stream_state["cache_usage"] is not None):
                                request_pool.record_cache_usage(
                                    entry, *stream_state["cache_usage"], session_id,
                                )
                            logger.info(
                                f"{_tag(log_method, path, provider, model_name, client_ip)}"
                                f"{key_tag} "
                                f"Responses流结束 status={stream_status} HTTP={response.status_code} "
                                f"总{time.time() - start:.2f}s"
                            )
                        elif stream_status == "cancelled":
                            logger.info(
                                f"{_tag(log_method, path, provider, model_name, client_ip)}"
                                f"{key_tag} "
                                f"Responses流客户端已结束 HTTP={response.status_code} "
                                f"总{time.time() - start:.2f}s"
                            )
                        else:
                            logger.warning(
                                f"{_tag(log_method, path, provider, model_name, client_ip)}"
                                f"{key_tag} "
                                f"Responses流失败 status={stream_status} HTTP={response.status_code}"
                                f"{error_tag} 总{time.time() - start:.2f}s"
                            )
                        extra = {"stream_status": stream_status}
                        if stream_error_status:
                            extra["stream_error_status"] = stream_error_status
                        extra.update(usage_extra)
                        await write_log(response.status_code, succeeded, **extra)
                        log_written = True
                    elif (cache_body is not None and response.status_code < 400
                          and not stream_override
                          and request_pool is not None and entry is not None):
                        try:
                            cache_usage = _response_cache_usage(json.loads(cache_body))
                        except (TypeError, ValueError, UnicodeDecodeError):
                            cache_usage = None
                        if cache_usage is not None:
                            request_pool.record_cache_usage(
                                entry, *cache_usage, session_id,
                            )
                    if not log_written:
                        succeeded = response.status_code < 400 and not stream_override
                        extra = dict(usage_extra)
                        if stream_override:
                            extra["stream_status"] = stream_override
                        await write_log(response.status_code, succeeded, **extra)
        return StreamingResponse(body_gen(), status_code=response.status_code, headers=headers, media_type=response.headers.get("content-type"))
    return health, stats_page, stats_api, logs_page, logs_history, logs_stream, requests_page, requests_api, admin_asset, proxy
