"""S12: production logging and writer serialization use the central redactor."""

import json
import logging

from supertable.data_writer import _safe_json
from supertable.logging import JSONFormatter, TextFormatter


MARKER = "unit-test-production-marker"
URL = f"https://lake.test/object?X-Amz-Signature={MARKER}"


def _record():
    return logging.makeLogRecord({
        "name": "supertable.test", "levelno": logging.ERROR, "levelname": "ERROR",
        "msg": f"request failed for {URL}", "args": (),
        "exc_info": None, "event": "proxy_error", "error": f"Bearer {MARKER}",
    })


def test_json_formatter_redacts_message_extra_and_exception():
    record = _record()
    try:
        raise RuntimeError(f"Bearer {MARKER}")
    except RuntimeError:
        import sys
        record.exc_info = sys.exc_info()
    document = json.loads(JSONFormatter().format(record))
    encoded = json.dumps(document)
    assert MARKER not in encoded
    assert "request failed" in document["message"]
    assert document["event"] == "proxy_error"


def test_text_formatter_redacts_messages_and_structured_errors():
    rendered = TextFormatter().format(_record())
    assert MARKER not in rendered
    assert "FAILED" in rendered


def test_default_color_formatter_redacts_message_and_structured_errors():
    from supertable.config import defaults

    record = _record()
    try:
        raise RuntimeError(f"Bearer {MARKER}")
    except RuntimeError:
        import sys
        record.exc_info = sys.exc_info()
    rendered = defaults.handler.format(record)
    assert MARKER not in rendered
    assert "request failed" in rendered
    assert "RuntimeError" in rendered


def test_writer_json_redacts_nested_secrets_and_fails_closed():
    encoded = _safe_json({"lineage": {"url": URL, "ordinary": "secret_orders"}})
    assert MARKER not in encoded
    assert "secret_orders" in encoded

    class Unprintable:
        def __str__(self):
            raise RuntimeError("must not escape")

    encoded = _safe_json(Unprintable())
    assert "must not escape" not in encoded
