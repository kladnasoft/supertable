# route: supertable.utils.diagnostic_redaction
"""Fail-closed redaction for values that cross a diagnostic trust boundary."""

from __future__ import annotations

import re
from typing import Any, Iterable

_MAX_TYPE_NAME = 64
_MAX_DIAGNOSTIC_CHARS = 16_000
_MAX_PATH_CHARS = 1024
# Longest client address in a log line or audit event; an IPv6 address with a
# zone has fewer characters.
MAX_CLIENT_IP = 64
_MAX_DEPTH = 32
_REDACTED = "<redacted>"
_FAILED = "<redaction failed>"

_SENSITIVE_NAME = (
    r"(?:secret|password|passwd|access[._-]?key|account[._-]?key|"
    r"session[._-]?token|api[._-]?key|authorization|credential|signature|"
    r"bearer|private[._-]?key|fernet[._-]?key|proof[._-]?key|sas[._-]?token|token)"
)
# Every pattern below is applied in one pass over the text: a name is matched
# once, from its first character, and judged afterwards. A pattern that looks
# for the sensitive word itself, with any characters around it, starts again
# at every word of "a-a-a-..." and reads to the end each time: 4,000 such
# characters in a URL path held the process for seconds.
_SENSITIVE_WORD = re.compile(r"(?i)" + _SENSITIVE_NAME)
# A name begins behind an encoded "=" as well, though that ends in a letter.
_ASSIGNED_NAME = re.compile(
    r"(?i)(?:(?<![a-z0-9_.-])|(?<=%3D))([a-z0-9_.-]+)\s*(?:=|%3D)\s*"
)
_ASSIGNED_VALUE = re.compile(r"\"[^\"]*\"|'[^']*'|[^\s;,&]+")
_WORD_EDGE = re.compile(r"(?i)\b|(?<=%3D)")
_SIG = re.compile(r"(?i)(?:\b|(?<=%3D|%26|%3F))sig")
_JSON_NAME = re.compile(r"\"([^\"]*)(?=\"\s*:)")
_JSON_VALUE = re.compile(r"\"\s*:\s*(\"[^\"]*\"|'[^']*')")
_HEADER_FIELD = re.compile(
    r"(?i)(\b(?:authorization|proxy-authorization|x-api-key|x-amz-security-token)"
    r"\s*:\s*)([^\r\n,;]+)"
)
_BEARER = re.compile(r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/=-]+")
_URL_USERINFO = re.compile(
    r"(?i)(?<![a-z0-9+.-])([a-z0-9+.-]+)://[^/@\s]+@"
)
_SCHEME_START = re.compile(r"(?i)\b[a-z]")


def _bounded(text: str) -> str:
    if len(text) > _MAX_DIAGNOSTIC_CHARS:
        return text[:_MAX_DIAGNOSTIC_CHARS] + "…<truncated>"
    return text


def _mask_userinfo(match: re.Match) -> str:
    if _SCHEME_START.search(match.string, *match.span(1)) is None:
        return match.group(0)
    return match.group(1) + "://" + _REDACTED + "@"


def _contains_word(words: re.Pattern, text: str, start: int, end: int) -> bool:
    """Whether the name ``text[start:end]`` holds one of *words*, counted
    from the first place in it where a word can begin."""
    edge = _WORD_EDGE.search(text, start, end)
    return edge is not None and words.search(text, edge.start(), end) is not None


def _is_sensitive_assignment(text: str, start: int, end: int) -> bool:
    if text[end - 1] in ".-":
        return False
    return (
        _contains_word(_SENSITIVE_WORD, text, start, end)
        or (end - start >= 3 and _SIG.match(text, end - 3, end) is not None)
    )


def _is_secret_assignment(text: str, start: int, end: int) -> bool:
    return _contains_word(_SECRET_WORD, text, start, end)


def _mask_values(text: str, names: re.Pattern, is_sensitive, values: re.Pattern, mask) -> str:
    """Replace the value after every name of *names* that *is_sensitive*.

    The value of a harmless name is not skipped: in ``a=password=b`` it is
    the next name.
    """
    pieces = []
    kept = position = 0
    while True:
        name = names.search(text, position)
        if name is None:
            break
        position = name.end()
        if not is_sensitive(text, *name.span(1)):
            continue
        value = values.match(text, position)
        if value is None:
            continue
        pieces.append(text[kept:position])
        pieces.append(mask(value))
        kept = position = value.end()
    if not pieces:
        return text
    pieces.append(text[kept:])
    return "".join(pieces)


def _mask_whole(_value: re.Match) -> str:
    return _REDACTED


def _mask_json(match: re.Match) -> str:
    value = match.group(1)
    before = match.string[match.start():match.start(1)]
    return before + value[:1] + _REDACTED + value[-1:]


def _is_sensitive_json_name(text: str, start: int, end: int) -> bool:
    return _SENSITIVE_WORD.search(text, start, end) is not None


def redact_text(value, *, bounded: bool = True) -> str:
    """Return text without credentials, signatures, or bearer tokens, cut
    unless *bounded* is false: that is for a caller with a limit of its own.

    Parser or conversion failures return a fixed placeholder rather than the
    original payload. Ordinary words such as ``secret_orders`` are unchanged
    unless they actually name a field or assignment carrying a value.
    """
    try:
        text = str(value)
        # The whole text is searched and only the result is cut: a secret in
        # quotes that runs over the cut would no longer be known as one.
        text = _URL_USERINFO.sub(_mask_userinfo, text)
        text = _mask_values(
            text, _ASSIGNED_NAME, _is_sensitive_assignment, _ASSIGNED_VALUE, _mask_whole,
        )
        text = _mask_values(
            text, _JSON_NAME, _is_sensitive_json_name, _JSON_VALUE, _mask_json,
        )
        text = _HEADER_FIELD.sub(lambda match: match.group(1) + _REDACTED, text)
        text = _BEARER.sub(lambda match: match.group(1) + _REDACTED, text)
        return _bounded(text) if bounded else text
    except Exception:  # noqa: BLE001 - diagnostics must fail closed
        return _FAILED


def loggable_path(path: str) -> str:
    """The URL path of a request for a log line or an audit event: whole, or
    redacted and cut when it is longer than any real one."""
    if len(path) <= _MAX_PATH_CHARS:
        return path
    return redact_text(path)[:_MAX_PATH_CHARS] + "…<truncated>"


_SQL_WORD = re.compile(r"[^\s'\"]+")
_PLAN_WORD = re.compile(r"[^\s\u2502]+")


def hide_url_queries(plan: str, statements: Iterable[str]) -> str:
    """*plan*, as DuckDB draws it, without what follows the ``?`` of the URLs
    in *statements*, the SQL the files were named in.

    An analysed plan lists the files it read.  The name of a file read through
    a signed URL is that URL, and whoever has it reads the file.  DuckDB draws
    the plan as boxes and breaks a long name over their lines, often beside
    another box, so the name stands nowhere in one piece and
    :func:`redact_text` finds no signature.  The pieces are known by what they
    are pieces of.
    """
    queries = {word.partition("?")[2] for statement in statements
               for word in _SQL_WORD.findall(statement or "") if "://" in word} - {""}
    if not queries:
        return plan
    known = "\n".join(queries)
    # cut: whether the line held a piece.  A piece too short to be told from
    # any other word is looked for on the line after such a one alone: it is
    # the end of a name.
    lines, cut = [], False
    for line in plan.split("\n"):
        previous, cut = cut, False

        def without(match):
            nonlocal cut
            word = match.group()
            piece = word.strip(",")
            name, mark, query = piece.partition("?")
            if mark and (not query or query in known):
                hidden = word.replace(piece, name + mark + "..."[:len(query)].ljust(len(query)), 1)
            elif piece and ((len(piece) >= 8 and piece in known)
                            or (previous and any(end.endswith(piece) for end in queries))):
                hidden = " " * len(word)
            else:
                return word
            cut = True
            return hidden

        lines.append(_PLAN_WORD.sub(without, line))
    return "\n".join(lines)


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
            "privatekey", "fernetkey", "proofkey", "signature", "storagekey", "bearer",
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


_SECRET_WORD = re.compile(
    r"(?i)secret|password|token|signature|credential|access[_-]?key|connection[_-]?string"
)
_SECRET_NAME = re.compile(r"(?i)(?<![a-z0-9_.-])([a-z0-9_.-]+)\s*[=:]\s*")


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
    text = _URL_USERINFO.sub(_mask_userinfo, text)
    text = _mask_values(
        text, _SECRET_NAME, _is_secret_assignment, _ASSIGNED_VALUE, _mask_whole,
    )
    return _BEARER.sub(r"\1<redacted>", text)


# What the text of a failed read begins with -> the sentence that says as much
# and quotes nothing.  The sentences are those a host answers its callers with.
_FAILURES = (
    (tuple(f"{kind} Error:" for kind in (
        "Binder", "Catalog", "Conversion", "Decimal", "Divide by Zero",
        "Expression", "Invalid Input", "Invalid type", "Mismatch Type",
        "Not implemented", "Object Size", "Out of Range",
        "Parameter Not Allowed", "Parameter Not Resolved", "Parser",
        "Sequence", "Syntax", "Unknown Type",
    )), "The query cannot be run as it is written: check the names of its columns "
        "and functions, and the types and values it compares or converts"),
    (("Out of Memory Error:",),
     "The query needs more memory than it may use; read fewer rows or columns, "
     "or join, group and sort less of them at a time"),
    (("IO Error:", "HTTP Error:", "Could not read the data files",
      "Lost the storage connection while reading data files",
      "Reading the data files timed out", "cannot establish the deletion vector"),
     "The data files of the query's tables could not be read; try again in a moment"),
)


def failure_sentence(text: str) -> str:
    """What kind of failure *text*, the error of a read, tells of.

    The engine's own text can quote a value: ``Could not convert string 'S-1'
    to INT32``.  Only what it begins with is looked at, since the rest can
    quote the query too.
    """
    for beginnings, sentence in _FAILURES:
        if str(text).startswith(beginnings):
            return sentence
    return "Query execution failed"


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
