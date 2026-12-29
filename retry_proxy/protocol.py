"""OpenAI Responses ↔ Anthropic Messages 协议转换。

号池里 Claude 模型只出现在 ``platform=anthropic`` 的分组，这些分组只登记了
``messages`` 端点。为了让只会说 Responses 协议的客户端（Codex 等）也能用上
这些分组，这里把 Responses 请求改写成 Messages 请求，并把上游响应（JSON 或
SSE）翻译回 Responses 形状。

不支持的请求直接返回 ``None``，调用方保持原有的「无兼容路由」报错，避免把
无法正确翻译的请求发出去：

- ``previous_response_id``：需要服务端会话状态，翻译后无法续轮。
- 结构化输出（``text.format``）与 Responses 内置工具（web_search 等）：Messages
  没有等价协议。
- ``reasoning`` 加密推理内容：无法跨协议回传，单向丢弃。
"""

import json
import re
import time
import uuid

ANTHROPIC_VERSION = "2023-06-01"

_DEFAULT_MAX_TOKENS = 8192
_RESPONSES_PATH = re.compile(r"/responses/?$", re.IGNORECASE)
_TEXT_PART_TYPES = frozenset({"input_text", "output_text", "text", "summary_text"})
_CUSTOM_TOOL_INPUT_SCHEMA = {
    "type": "object",
    "properties": {"input": {"type": "string"}},
    "required": ["input"],
    "additionalProperties": False,
}
_ANTHROPIC_ERROR_STATUS = {
    "authentication_error": 401,
    "permission_error": 403,
    "not_found_error": 404,
    "request_too_large": 413,
    "rate_limit_error": 429,
    "overloaded_error": 529,
    "invalid_request_error": 400,
    "api_error": 500,
}
# 客户端回传的 item 类型中，直接丢弃且不影响上下文的部分。
_DROPPED_ITEM_TYPES = frozenset({
    "reasoning", "item_reference", "input_file",
    "web_search_call", "file_search_call", "computer_call", "computer_call_output",
    "code_interpreter_call", "mcp_call", "mcp_list_tools", "mcp_approval_request",
    "mcp_approval_response", "local_shell_call", "local_shell_call_output",
    "tool_search_call", "tool_search_output",
})


def messages_url(url):
    """把 Responses 转发地址改写成 Messages 地址；无法改写时返回空串。"""
    base, separator, query = str(url or "").partition("?")
    if not _RESPONSES_PATH.search(base):
        return ""
    converted = _RESPONSES_PATH.sub("/messages", base)
    return converted + (separator + query if separator else "")


def convert_request(body):
    """把 Responses 请求正文改写为 Messages 请求。

    返回 ``(body_bytes, info)``，``info["custom_tools"]`` 记录被展开成函数工具的
    Responses 自定义工具名，响应方向需要用它还原成 ``custom_tool_call``。
    不支持的请求返回 ``None``。
    """
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    model = str(payload.get("model") or "").strip()
    if not model:
        return None
    if payload.get("previous_response_id"):
        # 续轮依赖服务端保存的上下文，翻译后无法还原。
        return None
    text_format = payload.get("text")
    if isinstance(text_format, dict) and text_format.get("format"):
        # Messages 没有结构化输出协议，静默丢弃会让客户端解析失败。
        return None

    messages, system_parts = _convert_input(
        payload.get("input"), payload.get("instructions"),
    )
    if not messages:
        return None

    converted = {
        "model": model,
        "messages": messages,
        "max_tokens": _max_tokens(payload),
    }
    if system_parts:
        converted["system"] = "\n\n".join(system_parts)
    if payload.get("stream") is True:
        converted["stream"] = True
    for key in ("temperature", "top_p"):
        value = payload.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            converted[key] = value

    tools, custom_tools = _convert_tools(payload.get("tools"))
    if tools:
        converted["tools"] = tools
        tool_choice = _convert_tool_choice(
            payload.get("tool_choice"), payload.get("parallel_tool_calls"),
        )
        if tool_choice:
            converted["tool_choice"] = tool_choice
    return json.dumps(converted, ensure_ascii=False).encode("utf-8"), {
        "custom_tools": tuple(sorted(custom_tools)),
    }


def convert_response(body, model=""):
    """把 Messages 的 JSON 响应翻译成 Responses 响应对象。"""
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        return body
    if not isinstance(payload, dict) or payload.get("type") == "error":
        return convert_error_body(body)
    output = []
    for block in payload.get("content") or []:
        item = _output_item(block, ())
        if item is not None:
            output.append(item)
    return _dump(_response_object(
        model or str(payload.get("model") or ""),
        output,
        payload.get("usage"),
        payload.get("stop_reason"),
        response_id=payload.get("id"),
    ))


def convert_error_body(body):
    """把 Anthropic 的 error 对象包装成 Responses / OpenAI 的错误形状。"""
    try:
        payload = json.loads(body or b"")
    except (TypeError, ValueError, UnicodeDecodeError):
        return body
    if not isinstance(payload, dict):
        return body
    error = payload.get("error")
    if not isinstance(error, dict) or not isinstance(error.get("message"), str):
        return body
    kind = str(error.get("type") or "api_error")
    converted = {"error": {
        "message": error["message"],
        "type": kind,
        "code": str(error.get("code") or kind),
    }}
    status = _ANTHROPIC_ERROR_STATUS.get(kind)
    if status is not None:
        converted["error"]["status_code"] = status
    return _dump(converted)


def new_stream_translator(model="", custom_tools=()):
    return MessagesStreamTranslator(model, custom_tools)


def _dump(payload):
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _max_tokens(payload):
    value = payload.get("max_output_tokens")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return _DEFAULT_MAX_TOKENS
    value = int(value)
    return value if value > 0 else _DEFAULT_MAX_TOKENS


# ---------------------------------------------------------------- 请求方向


def _convert_input(raw_input, instructions=None):
    if isinstance(raw_input, str):
        items = [{"type": "message", "role": "user", "content": raw_input}]
    elif isinstance(raw_input, list):
        items = raw_input
    else:
        items = []

    system_parts = []
    if isinstance(instructions, str) and instructions.strip():
        system_parts.append(instructions)
    messages = []
    for item in items:
        if not isinstance(item, dict):
            continue
        kind = str(item.get("type") or ("message" if item.get("role") else ""))
        if kind in ("", "message") and item.get("role"):
            role = str(item.get("role")).lower()
            blocks = _content_blocks(item.get("content"))
            if role in ("system", "developer"):
                system_parts.extend(
                    block["text"] for block in blocks if block.get("type") == "text"
                )
                continue
            _append_message(messages, "assistant" if role == "assistant" else "user", blocks)
        elif kind == "function_call":
            call_id = _call_id(item)
            name = str(item.get("name") or "").strip()
            if call_id and name:
                _append_message(messages, "assistant", [{
                    "type": "tool_use", "id": call_id, "name": name,
                    "input": _tool_input(item.get("arguments")),
                }])
        elif kind == "custom_tool_call":
            call_id = _call_id(item)
            name = str(item.get("name") or "").strip()
            if call_id and name:
                _append_message(messages, "assistant", [{
                    "type": "tool_use", "id": call_id, "name": name,
                    "input": {"input": _text_value(item.get("input"))},
                }])
        elif kind in ("function_call_output", "custom_tool_call_output"):
            call_id = _call_id(item)
            if call_id:
                _append_message(messages, "user", [{
                    "type": "tool_result", "tool_use_id": call_id,
                    "content": _tool_result_content(item.get("output")),
                }])
        # 其余 item 类型（推理、内置工具调用等）不参与 Messages 上下文
    return messages, system_parts


def _append_message(messages, role, blocks):
    if not blocks:
        return
    if messages and messages[-1]["role"] == role:
        messages[-1]["content"].extend(blocks)
        return
    messages.append({"role": role, "content": list(blocks)})


def _call_id(item):
    return str(item.get("call_id") or item.get("id") or "").strip()


def _text_value(value):
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _tool_input(arguments):
    if isinstance(arguments, dict):
        return arguments
    try:
        parsed = json.loads(arguments or "")
    except (TypeError, ValueError, UnicodeDecodeError):
        parsed = None
    if isinstance(parsed, dict):
        return parsed
    return {"input": _text_value(arguments)}


def _tool_result_content(output):
    if isinstance(output, str):
        return output
    if isinstance(output, list):
        blocks = _content_blocks(output)
        return blocks or ""
    if output is None:
        return ""
    return _text_value(output)


def _content_blocks(content):
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content else []
    if not isinstance(content, dict) and not isinstance(content, list):
        return []
    parts = content if isinstance(content, list) else [content]
    blocks = []
    for part in parts:
        if isinstance(part, str):
            if part:
                blocks.append({"type": "text", "text": part})
            continue
        if not isinstance(part, dict):
            continue
        kind = str(part.get("type") or "")
        if kind in _TEXT_PART_TYPES or (not kind and "text" in part):
            text = part.get("text")
            if isinstance(text, str) and text:
                blocks.append({"type": "text", "text": text})
            continue
        if kind in ("refusal",):
            text = part.get("refusal")
            if isinstance(text, str) and text:
                blocks.append({"type": "text", "text": text})
            continue
        if kind in ("input_image", "image_url"):
            block = _image_block(part)
            if block is not None:
                blocks.append(block)
            continue
        if kind in _DROPPED_ITEM_TYPES:
            continue
        # 未知类型但带 text 字段时按文本处理，避免丢掉用户内容
        text = part.get("text")
        if isinstance(text, str) and text:
            blocks.append({"type": "text", "text": text})
    return blocks


def _image_block(part):
    url = part.get("image_url")
    if isinstance(url, dict):
        url = url.get("url")
    if not isinstance(url, str) or not url:
        return None
    if url.startswith("data:"):
        header, _, data = url.partition(",")
        media_type = header[5:].split(";", 1)[0] or "image/png"
        if not data:
            return None
        return {"type": "image", "source": {
            "type": "base64", "media_type": media_type, "data": data,
        }}
    return {"type": "image", "source": {"type": "url", "url": url}}


def _convert_tools(tools):
    if not isinstance(tools, list):
        return [], set()
    converted = []
    custom = set()
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        name = str(tool.get("name") or "").strip()
        if not name:
            # Responses 内置工具（web_search / computer / mcp 等）没有 Messages 等价物
            continue
        kind = str(tool.get("type") or "function")
        description = tool.get("description")
        description = description if isinstance(description, str) else ""
        if kind == "custom":
            # 自定义（freeform）工具展开成只有一个 input 字符串参数的函数，
            # 响应方向再按记录的名字还原成 custom_tool_call。
            custom.add(name)
            converted.append({
                "name": name,
                "description": description,
                "input_schema": _CUSTOM_TOOL_INPUT_SCHEMA,
            })
            continue
        if kind != "function":
            continue
        schema = tool.get("parameters")
        if not isinstance(schema, dict):
            schema = {"type": "object", "properties": {}}
        entry = {"name": name, "input_schema": schema}
        if description:
            entry["description"] = description
        converted.append(entry)
    return converted, custom


def _convert_tool_choice(choice, parallel_tool_calls):
    converted = None
    if isinstance(choice, str):
        converted = {
            "auto": {"type": "auto"},
            "none": {"type": "none"},
            "required": {"type": "any"},
        }.get(choice.lower())
    elif isinstance(choice, dict):
        kind = str(choice.get("type") or "")
        if kind in ("function", "custom"):
            name = str(choice.get("name") or "").strip()
            if name:
                converted = {"type": "tool", "name": name}
    if parallel_tool_calls is False:
        converted = dict(converted or {"type": "auto"})
        converted["disable_parallel_tool_use"] = True
    return converted


# ---------------------------------------------------------------- 响应方向


def _usage(usage):
    if not isinstance(usage, dict):
        return None
    # Anthropic 的 input_tokens 只统计未命中缓存的输入，缓存读/写单独计；
    # OpenAI/Responses 的 input_tokens 包含缓存部分，cached_tokens 是其子集。
    input_tokens = _int(usage.get("input_tokens"))
    cached = _int(usage.get("cache_read_input_tokens"))
    total_input = input_tokens + cached + _int(usage.get("cache_creation_input_tokens"))
    output_tokens = _int(usage.get("output_tokens"))
    return {
        "input_tokens": total_input,
        "input_tokens_details": {"cached_tokens": cached},
        "output_tokens": output_tokens,
        "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": total_input + output_tokens,
    }


def _int(value):
    if isinstance(value, bool):
        return 0
    try:
        number = int(value)
    except (TypeError, ValueError):
        return 0
    return number if number > 0 else 0


def _stop_status(stop_reason):
    if stop_reason == "max_tokens":
        return "incomplete", {"reason": "max_output_tokens"}
    if stop_reason == "refusal":
        return "incomplete", {"reason": "content_filter"}
    return "completed", None


def _response_object(model, output, usage, stop_reason, response_id=None,
                     status=None, incomplete_details=None):
    if status is None:
        status, incomplete_details = _stop_status(stop_reason)
    return {
        "id": response_id or ("resp_" + uuid.uuid4().hex),
        "object": "response",
        "created_at": int(time.time()),
        "status": status,
        "model": model,
        "output": output,
        "usage": _usage(usage),
        "error": None,
        "incomplete_details": incomplete_details,
        "metadata": {},
    }


def _message_item(text, item_id=None, status="completed"):
    return {
        "type": "message",
        "id": item_id or ("msg_" + uuid.uuid4().hex),
        "role": "assistant",
        "status": status,
        "content": [{"type": "output_text", "text": text, "annotations": []}],
    }


def _tool_item(block, custom_tools):
    name = str(block.get("name") or "")
    call_id = str(block.get("id") or "")
    tool_input = block.get("input")
    if name in custom_tools:
        return {
            "type": "custom_tool_call",
            "id": "ctc_" + uuid.uuid4().hex,
            "call_id": call_id,
            "name": name,
            "input": _custom_input(tool_input),
            "status": "completed",
        }
    arguments = tool_input if isinstance(tool_input, dict) else {}
    return {
        "type": "function_call",
        "id": "fc_" + uuid.uuid4().hex,
        "call_id": call_id,
        "name": name,
        "arguments": json.dumps(arguments, ensure_ascii=False),
        "status": "completed",
    }


def _custom_input(tool_input):
    if isinstance(tool_input, dict):
        value = tool_input.get("input")
        if isinstance(value, str):
            return value
        if value is not None:
            return _text_value(value)
    return _text_value(tool_input)


def _output_item(block, custom_tools):
    if not isinstance(block, dict):
        return None
    kind = block.get("type")
    if kind == "text":
        text = block.get("text")
        return _message_item(text, status="completed") if isinstance(text, str) and text else None
    if kind == "tool_use":
        return _tool_item(block, custom_tools)
    # thinking / redacted_thinking 不回传
    return None


class MessagesStreamTranslator:
    """把 Messages SSE 逐块翻译成 Responses SSE。"""

    def __init__(self, model="", custom_tools=()):
        self.model = model
        self.custom_tools = set(custom_tools or ())
        self.buffer = b""
        self.pending_cr = False
        self.sequence = 0
        self.response_id = "resp_" + uuid.uuid4().hex
        self.created_at = int(time.time())
        self.started = False
        self.finished = False
        self.failed = False
        self.usage = {}
        self.stop_reason = ""
        self.output_index = 0
        self.items = []
        self.blocks = {}

    # -- 对外接口 -------------------------------------------------------

    def feed(self, chunk):
        if not chunk:
            return b""
        if self.pending_cr:
            chunk = b"\r" + chunk
            self.pending_cr = False
        if chunk.endswith(b"\r"):
            chunk = chunk[:-1]
            self.pending_cr = True
        self.buffer += chunk
        out = []
        while b"\n\n" in self.buffer:
            frame, self.buffer = self.buffer.split(b"\n\n", 1)
            payload = self._frame(frame.replace(b"\r\n", b"\n"))
            if payload:
                out.append(payload)
        return b"".join(out)

    def finish(self):
        return b""

    # -- 帧处理 ---------------------------------------------------------

    def _frame(self, frame):
        data_lines = [line[5:].strip() for line in frame.split(b"\n")
                      if line.startswith(b"data:")]
        if not data_lines:
            return b""
        try:
            event = json.loads(b"\n".join(data_lines))
        except (TypeError, ValueError, UnicodeDecodeError):
            return b""
        if not isinstance(event, dict):
            return b""
        return self._dispatch(str(event.get("type") or ""), event)

    def _dispatch(self, kind, event):
        if kind == "message_start":
            message = event.get("message") if isinstance(event.get("message"), dict) else {}
            self._merge_usage(message.get("usage"))
            if isinstance(message.get("model"), str) and message["model"]:
                self.model = message["model"]
            return self._ensure_started()
        if kind == "content_block_start":
            return self._block_start(event)
        if kind == "content_block_delta":
            return self._block_delta(event)
        if kind == "content_block_stop":
            return self._block_stop(event)
        if kind == "message_delta":
            delta = event.get("delta") if isinstance(event.get("delta"), dict) else {}
            if isinstance(delta.get("stop_reason"), str):
                self.stop_reason = delta["stop_reason"]
            self._merge_usage(event.get("usage"))
            return b""
        if kind == "message_stop":
            return self._complete()
        if kind == "error":
            return self._error(event)
        return b""  # ping 等事件对 Responses 客户端无意义

    def _block_start(self, event):
        block = event.get("content_block") if isinstance(event.get("content_block"), dict) else {}
        index = event.get("index")
        kind = block.get("type")
        if kind == "text":
            out = [self._ensure_started()]
            item_id = "msg_" + uuid.uuid4().hex
            item = _message_item("", item_id=item_id, status="in_progress")
            state = {"kind": "text", "id": item_id, "text": ""}
            out.append(self._event("response.output_item.added", {
                "output_index": self.output_index, "item": item,
            }))
            out.append(self._event("response.content_part.added", {
                "item_id": item_id, "output_index": self.output_index,
                "content_index": 0,
                "part": {"type": "output_text", "text": "", "annotations": []},
            }))
            self.blocks[index] = state
            return b"".join(out)
        if kind == "tool_use":
            out = [self._ensure_started()]
            name = str(block.get("name") or "")
            call_id = str(block.get("id") or "")
            if name in self.custom_tools:
                item_id = "ctc_" + uuid.uuid4().hex
                item = {"type": "custom_tool_call", "id": item_id,
                        "call_id": call_id, "name": name, "input": "",
                        "status": "in_progress"}
                state = {"kind": "custom", "id": item_id, "call_id": call_id,
                         "name": name, "arguments": "", "input": ""}
            else:
                item_id = "fc_" + uuid.uuid4().hex
                item = {"type": "function_call", "id": item_id,
                        "call_id": call_id, "name": name, "arguments": "",
                        "status": "in_progress"}
                state = {"kind": "function", "id": item_id, "call_id": call_id,
                         "name": name, "arguments": ""}
            out.append(self._event("response.output_item.added", {
                "output_index": self.output_index, "item": item,
            }))
            self.blocks[index] = state
            return b"".join(out)
        # thinking / redacted_thinking 丢弃
        return self._ensure_started()

    def _block_delta(self, event):
        state = self.blocks.get(event.get("index"))
        if state is None:
            return b""
        delta = event.get("delta") if isinstance(event.get("delta"), dict) else {}
        kind = delta.get("type")
        if state["kind"] == "text" and kind == "text_delta":
            text = delta.get("text")
            if not isinstance(text, str) or not text:
                return b""
            state["text"] += text
            return self._event("response.output_text.delta", {
                "item_id": state["id"], "output_index": self.output_index,
                "content_index": 0, "delta": text,
            })
        if kind == "input_json_delta":
            fragment = delta.get("partial_json")
            if not isinstance(fragment, str):
                return b""
            state["arguments"] += fragment
            if state["kind"] == "function":
                return self._event("response.function_call_arguments.delta", {
                    "item_id": state["id"], "output_index": self.output_index,
                    "delta": fragment,
                })
            return b""
        return b""

    def _block_stop(self, event):
        state = self.blocks.pop(event.get("index"), None)
        if state is None:
            return b""
        out = []
        if state["kind"] == "text":
            out.append(self._event("response.output_text.done", {
                "item_id": state["id"], "output_index": self.output_index,
                "content_index": 0, "text": state["text"],
            }))
            part = {"type": "output_text", "text": state["text"], "annotations": []}
            out.append(self._event("response.content_part.done", {
                "item_id": state["id"], "output_index": self.output_index,
                "content_index": 0, "part": part,
            }))
            item = _message_item(state["text"], item_id=state["id"])
            out.append(self._event("response.output_item.done", {
                "output_index": self.output_index, "item": item,
            }))
            self.items.append(item)
        elif state["kind"] == "function":
            out.append(self._event("response.function_call_arguments.done", {
                "item_id": state["id"], "output_index": self.output_index,
                "arguments": state["arguments"],
            }))
            item = {"type": "function_call", "id": state["id"],
                    "call_id": state["call_id"], "name": state["name"],
                    "arguments": state["arguments"], "status": "completed"}
            out.append(self._event("response.output_item.done", {
                "output_index": self.output_index, "item": item,
            }))
            self.items.append(item)
        else:
            value = self._custom_value(state["arguments"])
            out.append(self._event("response.custom_tool_call_input.done", {
                "item_id": state["id"], "output_index": self.output_index,
                "input": value,
            }))
            item = {"type": "custom_tool_call", "id": state["id"],
                    "call_id": state["call_id"], "name": state["name"],
                    "input": value, "status": "completed"}
            out.append(self._event("response.output_item.done", {
                "output_index": self.output_index, "item": item,
            }))
            self.items.append(item)
        self.output_index += 1
        return b"".join(out)

    def _custom_value(self, arguments):
        try:
            parsed = json.loads(arguments or "")
        except (TypeError, ValueError, UnicodeDecodeError):
            parsed = None
        return _custom_input(parsed if isinstance(parsed, dict) else None)

    def _complete(self):
        if self.finished:
            return b""
        self.finished = True
        status, incomplete = _stop_status(self.stop_reason)
        kind = "response.completed" if status == "completed" else "response.incomplete"
        response = self._response(status=status, incomplete=incomplete)
        out = [self._ensure_started()]
        out.append(self._event(kind, {"response": response}))
        return b"".join(out)

    def _error(self, event):
        error = event.get("error") if isinstance(event.get("error"), dict) else {}
        kind = str(error.get("type") or "api_error")
        payload = {
            "type": "error",
            "code": str(error.get("code") or kind),
            "message": str(error.get("message") or "upstream error"),
            "param": None,
        }
        status = _ANTHROPIC_ERROR_STATUS.get(kind)
        if status is not None:
            payload["status_code"] = status
        self.failed = True
        self.finished = True
        return b"".join((self._ensure_started(), self._event("error", payload)))

    # -- 公共部分 -------------------------------------------------------

    def _ensure_started(self):
        if self.started:
            return b""
        self.started = True
        skeleton = self._response(status="in_progress")
        return b"".join((
            self._event("response.created", {"response": skeleton}),
            self._event("response.in_progress", {"response": skeleton}),
        ))

    def _response(self, status="in_progress", incomplete=None):
        return _response_object(
            self.model, list(self.items), self.usage, self.stop_reason,
            response_id=self.response_id, status=status,
            incomplete_details=incomplete,
        )

    def _event(self, kind, payload):
        self.sequence += 1
        data = {"type": kind, "sequence_number": self.sequence}
        data.update(payload)
        return (
            f"event: {kind}\ndata: "
            + json.dumps(data, ensure_ascii=False)
            + "\n\n"
        ).encode("utf-8")

    def _merge_usage(self, usage):
        if not isinstance(usage, dict):
            return
        for source, target in (
            ("input_tokens", "input_tokens"),
            ("output_tokens", "output_tokens"),
            ("cache_read_input_tokens", "cache_read_input_tokens"),
            ("cache_creation_input_tokens", "cache_creation_input_tokens"),
        ):
            value = usage.get(source)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                continue
            self.usage[target] = max(int(value), int(self.usage.get(target) or 0))
