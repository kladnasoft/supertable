# route: supertable.utils.diagnostic_redaction
"""Fail-closed redaction for values that cross a diagnostic trust boundary."""

from __future__ import annotations

import re
from typing import Any, Iterable

_MAX_TYPE_NAME = 64
_MAX_DIAGNOSTIC_CHARS = 16_000
_MAX_DEPTH = 32
_REDACTED = "<redacted>"
_FAILED = "<redaction failed>"

_SENSITIVE_NAME = (
    r"(?:secret|password|passwd|access[._-]?key|account[._-]?key|"
    r"session[._-]?token|api[._-]?key|authorization|credential|signature|"
    r"bearer|private[._-]?key|fernet[._-]?key|sas[._-]?token|token)"
)
_SENSITIVE_ASSIGNMENT = re.compile(
    r"(?i)(\b[a-z0-9_.-]*" + _SENSITIVE_NAME + r"[a-z0-9_.-]*\b|\bsig\b)"
    r"(\s*=\s*)(\"[^\"]*\"|'[^']*'|[^\s;,&]+)"
)
_JSON_FIELD = re.compile(
    r"(?i)(\"[^\"]*" + _SENSITIVE_NAME + r"[^\"]*\"\s*:\s*)"
    r"(\"[^\"]*\"|'[^']*')"
)
_HEADER_FIELD = re.compile(
    r"(?i)(\b(?:authorization|proxy-authorization|x-api-key|x-amz-security-token)"
    r"\s*:\s*)([^\r\n,;]+)"
)
_BEARER = re.compile(r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/=-]+")
_URL_USERINFO = re.compile(
    r"(?i)(\b[a-z][a-z0-9+.-]*://)[^\s/@:]+(?::[^\s/@]*)?@"
)


def _bounded(text: str) -> str:
    if len(text) > _MAX_DIAGNOSTIC_CHARS:
        return text[:_MAX_DIAGNOSTIC_CHARS] + "…<truncated>"
    return text


def _mask_json(match: re.Match) -> str:
    value = match.group(2)
    return match.group(1) + value[:1] + _REDACTED + value[-1:]


def redact_text(value) -> str:
    """Return bounded text without credentials, signatures, or bearer tokens.

    Parser or conversion failures return a fixed placeholder rather than the
    original payload. Ordinary words such as ``secret_orders`` are unchanged
    unless they actually name a field or assignment carrying a value.
    """
    try:
        text = str(value)
        text = _URL_USERINFO.sub(lambda match: match.group(1) + _REDACTED + "@", text)
        text = _SENSITIVE_ASSIGNMENT.sub(
            lambda match: match.group(1) + match.group(2) + _REDACTED, text,
        )
        text = _JSON_FIELD.sub(_mask_json, text)
        text = _HEADER_FIELD.sub(lambda match: match.group(1) + _REDACTED, text)
        text = _BEARER.sub(lambda match: match.group(1) + _REDACTED, text)
        return _bounded(text)
    except Exception:  # noqa: BLE001 - diagnostics must fail closed
        return _FAILED


def is_sensitive_name(name) -> bool:
    """Whether a field name itself declares that its value is a credential."""
    try:
        normalized = re.sub(r"[^a-z0-9]", "", str(name).lower())
        if not normalized:
            return False
        if normalized in {"sig", "gcpsajson"}:
            return True
        markers = (
            "secret", "password", "passwd", "token", "credential",
            "authorization", "apikey", "accesskey", "accountkey",
            "privatekey", "fernetkey", "signature", "storagekey",
        )
        return any(marker in normalized for marker in markers)
    except Exception:  # noqa: BLE001
        return True


def redact_data(value, *, _depth: int = 0, _seen=None):
    """Recursively redact nested diagnostic values while retaining their shape."""
    try:
        if _depth > _MAX_DEPTH:
            return _FAILED
        if isinstance(value, BaseException):
            return {
                "type": safe_exception_type(value),
                "message": redact_text(value),
            }
        if isinstance(value, str):
            return redact_text(value)
        if isinstance(value, bytes):
            return redact_text(value.decode("utf-8", errors="replace"))
        if value is None or isinstance(value, (bool, int, float)):
            return value

        seen = set() if _seen is None else _seen
        if isinstance(value, dict):
            identity = id(value)
            if identity in seen:
                return "<recursive>"
            seen.add(identity)
            try:
                cleaned = {}
                for key, item in value.items():
                    clean_key = redact_text(key) if isinstance(key, str) else key
                    cleaned[clean_key] = (
                        _REDACTED if is_sensitive_name(key)
                        else redact_data(item, _depth=_depth + 1, _seen=seen)
                    )
                return cleaned
            finally:
                seen.remove(identity)
        if isinstance(value, (list, tuple, set, frozenset)):
            identity = id(value)
            if identity in seen:
                return "<recursive>"
            seen.add(identity)
            try:
                items = [redact_data(item, _depth=_depth + 1, _seen=seen) for item in value]
                if isinstance(value, list):
                    return items
                if isinstance(value, tuple):
                    return tuple(items)
                return type(value)(items)
            finally:
                seen.remove(identity)
        return redact_text(value)
    except Exception:  # noqa: BLE001 - never fall back to the raw payload
        return _FAILED


_SECRET_ASSIGNMENT = re.compile(
    r"(?i)\b((?:[a-z0-9_.-]*(?:secret|password|token|signature|credential|"
    r"access[_-]?key|connection[_-]?string)[a-z0-9_.-]*)\s*[=:]\s*)"
    r"(?:\"[^\"]*\"|'[^']*'|[^\s,;&]+)"
)
_URL_USERINFO = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^/@\s]+@")


def redact_diagnostic(value: Any, *, secrets: Iterable[Any] = ()) -> Any:
    """Remove credentials and signed URL material from diagnostic structures."""
    secrets = tuple(secrets)
    if isinstance(value, dict):
        return {
            redact_diagnostic(key, secrets=secrets): redact_diagnostic(item, secrets=secrets)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [redact_diagnostic(item, secrets=secrets) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_diagnostic(item, secrets=secrets) for item in value)
    if value is None or isinstance(value, (bool, int, float)):
        return value

    text = value if isinstance(value, str) else str(value)
    for secret in sorted((str(item) for item in secrets if item is not None), key=len, reverse=True):
        if secret:
            text = text.replace(secret, "<redacted>")
    text = _URL_USERINFO.sub(r"\1<redacted>@", text)
    text = _SECRET_ASSIGNMENT.sub(r"\1<redacted>", text)
    return _BEARER.sub(r"\1<redacted>", text)


def safe_exception_type(exc: BaseException) -> str:
    """A log-safe name for an exception's type."""
    cls = type(exc)
    name = getattr(cls, "__name__", "") or ""

    if name.isidentifier() and len(name) <= _MAX_TYPE_NAME:
        return name

    module = getattr(cls, "__module__", "") or "unknown"
    for base in cls.__mro__[1:]:
        base_name = getattr(base, "__name__", "") or ""
        if base_name.isidentifier() and len(base_name) <= _MAX_TYPE_NAME:
            return f"{module}.{base_name}"
    return "Exception"
