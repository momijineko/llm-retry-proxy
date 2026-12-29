import json
import re

_IMAGE_SIZE_TIER_RE = re.compile(r"^(\d+)\s*[x×]\s*(\d+)$")


MODEL_REJECTION_CODES = {
    "invalid_model", "model_not_found", "unsupported_model",
    "model_not_supported", "model_unsupported", "model_access_denied",
    "model_disabled", "model_forbidden", "model_not_available",
    "model_not_allowed", "model_not_enabled",
}
MODEL_REJECTION_MESSAGE = re.compile(
    r"(?:\bmodel\b.{0,160}\b(?:does not exist|not found|is not supported|"
    r"unsupported|disabled|not available|not allowed|not enabled|forbidden|"
    r"access denied|permission denied|not permitted)\b"
    r"|\b(?:invalid|unsupported)\s+model\b"
    r"|模型.{0,160}(?:不存在|不支持|无效|已禁用|未启用|不可用|不允许|"
    r"无权限|没有权限|无可用渠道)"
    r"|分组.{0,160}(?:不支持|已禁用|未启用).{0,80}模型"
    r"|不支持(?:该|此)?模型)",
    re.IGNORECASE,
)

_GEMINI_ENDPOINT_PATH = re.compile(
    r"(?:^|/)models/[^/:]+:(?:generatecontent|streamgeneratecontent|"
    r"embedcontent|batchgeneratecontent)(?:/|$)",
    re.IGNORECASE,
)
_IMAGE_MODEL_MARKERS = (
    "image", "imagen", "nano-banana", "dall-e", "dalle", "flux",
    "seedream", "recraft", "ideogram", "stable-image",
    "stable-diffusion", "sdxl",
)
_IMAGE_MODEL_MARKER = re.compile(
    r"(?:^|[-_.])(?:" + "|".join(
        re.escape(marker) for marker in _IMAGE_MODEL_MARKERS
    ) + r")(?=$|[-_.]|\d)"
)


def classify_endpoint_family(path):
    """Return the route family used by capability filtering and rejection learning."""
    normalized = str(path or "").strip("/").lower()
    if not normalized:
        return ""
    if _GEMINI_ENDPOINT_PATH.search(normalized):
        return "gemini"
    segments = normalized.split("/")
    if "images" in segments:
        return "images"
    if len(segments) >= 2 and segments[-2:] == ["chat", "completions"]:
        return "chat"
    for family in ("responses", "messages", "embeddings", "audio", "realtime"):
        if family in segments:
            return family
    return ""


def parse_image_size_tier(body):
    """Parse OpenAI image ``size`` into a 1k/2k/4k price tier; '' when unknown.

    支持 ``1024x1024`` / ``1536x1024``（1K）、``2048x2048`` / ``2560x1440``（2K）、
    ``4096x4096`` / ``3840x2160``（4K）以及 ``1k``/``2k``/``4k`` 写法。
    """
    if not body:
        return ""
    try:
        payload = json.loads(body)
    except (ValueError, TypeError):
        return ""
    if not isinstance(payload, dict):
        return ""
    size = str(payload.get("size") or "").strip().lower()
    if size in ("1k", "2k", "4k"):
        return size
    match = _IMAGE_SIZE_TIER_RE.match(size)
    if not match:
        return ""
    width, height = int(match.group(1)), int(match.group(2))
    if width <= 0 or height <= 0:
        return ""
    longest = max(width, height)
    if longest <= 1536:
        return "1k"
    if longest <= 2560:
        return "2k"
    return "4k"


def is_image_model_name(model):
    """Recognize common image-generation model names, including vendor prefixes."""
    value = str(model or "").strip().lower()
    leaf = value.rsplit("/", 1)[-1]
    if "embed" in leaf:
        return False
    return _IMAGE_MODEL_MARKER.search(leaf) is not None


def is_model_rejection_response(status_code, body):
    """Recognize explicit model capability failures, including model-specific 403s."""
    if status_code not in (400, 403, 404, 422) or not body:
        return False
    try:
        payload = json.loads(body)
    except (ValueError, TypeError, UnicodeDecodeError):
        return False
    if not isinstance(payload, dict):
        return False

    error = payload.get("error", payload)
    stack = [error]
    messages = []
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            for key, item in value.items():
                if isinstance(item, (dict, list)):
                    stack.append(item)
                elif isinstance(item, str):
                    normalized = re.sub(r"[\s-]+", "_", item.strip().lower())
                    if key.lower() in ("code", "type", "reason") and normalized in MODEL_REJECTION_CODES:
                        return True
                    if key.lower() in ("message", "detail", "error_description"):
                        messages.append(item)
        elif isinstance(value, list):
            stack.extend(value)
    return any(MODEL_REJECTION_MESSAGE.search(message) for message in messages)
