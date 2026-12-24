"""Every log line passes the redaction, and some of its text is chosen by people
who are not signed in: the path of a request, its correlation ID, a column
alias. The patterns must read such a line once.

They used to look for ``any characters + "token" + any characters``, which
starts again at every word: a path of 4,000 characters ``a-a-a-...`` cost
seconds of CPU per log line, with all threads of the process stopped, and
``token-token-...`` eight times as much for every doubling.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest

from supertable.utils import diagnostic_redaction as redaction


@pytest.mark.parametrize("unit", [
    "a-", "a.", "token-", "-token", "password_", "a-a://", "a://b:", '"token', "token ", "= ", "a%3D", "token%3D",
])
@pytest.mark.parametrize("redact", [redaction.redact_text, redaction.redact_diagnostic])
def test_a_line_that_repeats_one_word_costs_no_more_than_any_other(redact, unit):
    text = (unit * 2000)[:2000]

    started = time.process_time()
    redact(text)

    # About 1 ms; the patterns before took 0.4 to 6 s for the first ones.
    assert time.process_time() - started < 0.25


# Each line as the patterns before this change left it.
@pytest.mark.parametrize("line, as_text, as_diagnostic", [
    ('password=abc',
     'password=<redacted>',
     'password=<redacted>'),
    ("x my-api-key = 'v w' y",
     'x my-api-key = <redacted> y',
     "x my-api-key = 'v w' y"),
    ('https://b/k?X-Amz-Signature=S&X-Amz-Expires=9',
     'https://b/k?X-Amz-Signature=<redacted>&X-Amz-Expires=9',
     'https://b/k?X-Amz-Signature=<redacted>&X-Amz-Expires=9'),
    ('where secret_orders = 5 and b = 1',
     'where secret_orders = <redacted> and b = 1',
     'where secret_orders = <redacted> and b = 1'),
    ('a=password=b',
     'a=password=<redacted>',
     'a=password=<redacted>'),
    ('design=5 sigma=6 _sig=7',
     'design=5 sigma=6 _sig=7',
     'design=5 sigma=6 _sig=7'),
    ('sv=1&sig=a%2Fb&se=2 x-sig = "q r"',
     'sv=1&sig=<redacted>&se=2 x-sig = <redacted>',
     'sv=1&sig=a%2Fb&se=2 x-sig = "q r"'),
    ('token-=1 token.=2 -token=3',
     'token-=1 token.=2 -token=<redacted>',
     'token-=<redacted> token.=<redacted> -token=<redacted>'),
    ('password=;x password=',
     'password=;x password=',
     'password=;x password='),
    ('token=\'a b\' token="a b',
     'token=<redacted> token=<redacted> b',
     'token=<redacted> token=<redacted> b'),
    ('étoken=1 é_x.token=2 é-token=3',
     'étoken=1 é_x.token=<redacted> é-token=<redacted>',
     'étoken=1 é_x.token=<redacted> é-token=<redacted>'),
    ('redis://user:p%2Fw@h:6379/0 _x://u:p@h 1x://u:p@h a.b://u@h',
     'redis://<redacted>@h:6379/0 _x://u:p@h 1x://u:p@h a.b://<redacted>@h',
     'redis://<redacted>@h:6379/0 _x://u:p@h 1x://u:p@h a.b://<redacted>@h'),
    ('{"session_token": "abc", "n": 1, "secret" : \'x\', "a": "token": "y"}',
     '{"session_token": "<redacted>", "n": 1, "secret" : \'<redacted>\', "a": "token": "<redacted>"}',
     '{"session_token": "abc", "n": 1, "secret" : \'x\', "a": "token": "y"}'),
    ('"token": 5, "token": "',
     '"token": 5, "token": "',
     '"token": 5, "token": "'),
    ('Authorization: Basic abc, next; x-api-key : k',
     'Authorization: <redacted>, next; x-api-key : <redacted>',
     'Authorization: Basic abc, next; x-api-key : k'),
    ('sent Bearer  abc.def-1 to',
     'sent Bearer  <redacted> to',
     'sent Bearer  <redacted> to'),
    ('token: abc connection_string=x;y access_key:z',
     'token: abc connection_string=x;y access_key:z',
     'token: <redacted> connection_string=<redacted>;y access_key:<redacted>'),
])
def test_the_same_text_is_redacted_as_before(line, as_text, as_diagnostic):
    assert redaction.redact_text(line) == as_text
    assert redaction.redact_diagnostic(line) == as_diagnostic


@pytest.mark.parametrize("line, redacted", [
    ("next=page%3Dtoken=abc", "next=page%3Dtoken=<redacted>"),
    ("url=x%3dX-Amz-Signature=beef", "url=x%3dX-Amz-Signature=<redacted>"),
    ("a%3Dmypassword.x%3Dabc", "a%3Dmypassword.x%3D<redacted>"),
    ("/k%3Fsv%3D1%26sig%3Dabc", "/k%3Fsv%3D1%26sig%3D<redacted>"),
    ("/k%3Fsig%3Dabc", "/k%3Fsig%3D<redacted>"),
    ("year%3Ddesign=5 a%3Db=6", "year%3Ddesign=5 a%3Db=6"),
])
def test_a_name_behind_an_encoded_sign_is_judged_like_any_other(line, redacted):
    """``%3D`` ends in a letter: the name after it was taken for the rest of a
    word, and the value of a token there was logged."""
    assert redaction.redact_text(line) == redacted


@pytest.mark.parametrize("secret", [
    'password="%s"', '{"session_token": "%s"}', "redis://user:%s@host:6379/0",
])
def test_a_secret_that_runs_over_the_cut_is_still_redacted(secret):
    """The text is cut after the redaction: cut before it, a quoted value has
    no closing quote and a URL no ``@``, and neither is seen as a secret."""
    cut = redaction._MAX_DIAGNOSTIC_CHARS
    text = "x" * (cut - 40) + " " + secret % ("hidden-part " * 20 if '"' in secret else "hidden-part-" * 20)

    assert "hidden" not in redaction.redact_text(text)


def _get(path, headers=()):
    """One request through RequestLoggingMiddleware; returns its log record
    and the correlation ID the handler saw."""
    pytest.importorskip("starlette")
    from starlette.responses import Response
    from supertable.logging import RequestLoggingMiddleware

    seen, records = [], []

    async def app(scope, receive, send):
        seen.append(scope["state"]["correlation_id"])
        await Response(status_code=404)(scope, receive, send)

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(_message):
        pass

    scope = {
        "type": "http", "method": "GET", "path": path, "raw_path": path.encode(),
        "query_string": b"", "headers": list(headers), "client": ("198.51.100.7", 1),
        "server": ("127.0.0.1", 80), "scheme": "http", "http_version": "1.1", "root_path": "",
    }
    handler = logging.Handler()
    handler.emit = records.append
    log = logging.getLogger("supertable.unit.access")
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    try:
        asyncio.run(RequestLoggingMiddleware(app, service="unit")(scope, receive, send))
    finally:
        log.removeHandler(handler)
        log.setLevel(logging.NOTSET)
    return records[0], seen[0]


def test_a_request_logs_a_bounded_path_and_correlation_id():
    from supertable.logging import CORRELATION_HEADER, JSONFormatter

    record, seen = _get(
        "/token-" + "token-" * 5000,
        [
            (CORRELATION_HEADER.lower().encode(), b"c" * 30_000),
            (b"x-forwarded-for", b"token-" * 5000 + b", 10.0.0.1"),
        ],
    )

    assert len(record.path) < 1100 and record.path.endswith("<truncated>")
    assert len(record.getMessage()) < 1200
    assert len(record.client_ip) == 64
    assert record.correlation_id == seen == "c" * 128
    line = json.loads(JSONFormatter("unit").format(record))
    assert (line["path"], line["correlation_id"]) == (record.path, seen)


def test_an_ordinary_request_is_logged_as_it_came():
    from supertable.logging import CORRELATION_HEADER

    path = "/api/v1/tables/" + "t" * 900
    record, seen = _get(path, [
        (CORRELATION_HEADER.lower().encode(), b"6488eafe78f9"),
        (b"x-forwarded-for", b"2001:db8:85a3:8d3:1319:8a2e:370:7348, 10.0.0.1"),
    ])

    assert record.path == path
    assert record.correlation_id == seen == "6488eafe78f9"
    assert record.client_ip == "2001:db8:85a3:8d3:1319:8a2e:370:7348"
