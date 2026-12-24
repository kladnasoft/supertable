# route: supertable.utils.tests.test_diagnostic_redaction
"""An exception type name can carry content, and it ends up in logs.

``safe_exception_type`` is called from request logging, so whatever it returns
crosses a trust boundary. A class name is normally a plain identifier, but a
dynamically constructed one can embed a table name, a path, or a token — and
then that string is what the log says.
"""

from __future__ import annotations

import time

import pytest

from supertable.utils.diagnostic_redaction import redact_diagnostic, redact_text, safe_exception_type


def test_builtin_exceptions_report_their_own_name():
    assert safe_exception_type(ValueError("x")) == "ValueError"
    assert safe_exception_type(TypeError()) == "TypeError"


def test_normal_custom_exception_reports_its_own_name():
    class TableNotFound(RuntimeError):
        pass

    assert safe_exception_type(TableNotFound()) == "TableNotFound"


def test_a_name_carrying_content_is_not_echoed():
    """The case this exists for: a class name built from a value.

    The leaked fragment must not survive into the returned string, because the
    caller writes that straight into a request log.
    """
    leaky = type("token st_od_abc123 for customers", (RuntimeError,), {})
    got = safe_exception_type(leaky())
    assert "st_od_abc123" not in got and "customers" not in got
    assert got.endswith("RuntimeError")


def test_an_absurdly_long_name_is_collapsed():
    long = type("E" * 500, (ValueError,), {})
    got = safe_exception_type(long())
    assert len(got) < 100 and got.endswith("ValueError")


def test_it_falls_back_to_the_nearest_usable_base():
    """Two unusable names deep, it keeps walking rather than giving up."""
    outer = type("bad name one", (ValueError,), {})
    inner = type("bad name two", (outer,), {})
    assert safe_exception_type(inner()).endswith("ValueError")


def test_base_exception_is_handled():
    assert safe_exception_type(KeyboardInterrupt()) == "KeyboardInterrupt"


def test_diagnostic_values_hide_urls_credentials_and_explicit_secrets():
    value = redact_diagnostic({
        "signed": "https://bucket.invalid/key?X-Amz-Signature=signature-value",
        "connection": "redis://user:password-value@localhost:6379/0",
        "auth": "Bearer bearer-value",
        "message": "failed with secret-value",
    }, secrets=["secret-value"])

    assert "signature-value" not in value["signed"]
    assert "password-value" not in value["connection"]
    assert "bearer-value" not in value["auth"]
    assert "secret-value" not in value["message"]


def test_diagnostic_redaction_preserves_ordinary_text_and_structure():
    value = {"message": "table is empty", "count": 0, "flags": [True, None]}
    assert redact_diagnostic(value) == value


@pytest.mark.parametrize("text", ["secret." * 350, "token-" * 400, "a." * 3_500, "Ab1+" * 5_000],
                         ids=["secret.", "token-", "a.", "Ab1+"])
@pytest.mark.parametrize("redact", [redact_text, redact_diagnostic])
def test_a_long_text_is_passed_once(redact, text):
    """The SQL of every read goes through here, and no other thread of the
    process runs meanwhile: ``SELECT secret.secret.secret...`` stopped a server
    for half a minute at 4,000 characters, eight times as long at 8,000."""
    before = time.process_time()

    redacted = redact(f"SELECT password=hunter2, {text} FROM t")

    assert time.process_time() - before < 0.8
    assert "hunter2" not in redacted and text[:2_000] in redacted


@pytest.mark.parametrize("redact", [redact_text, redact_diagnostic])
def test_what_is_redacted_is_what_was(redact):
    for text, shown in (
        ("--my.secret-key = abc, x=1", "--my.secret-key = <redacted>, x=1"),
        ("a=password=abc", "a=password=<redacted>"),
        ("x-token=abc&y=2", "x-token=<redacted>&y=2"),
        ("secret_orders o JOIN token.items i", "secret_orders o JOIN token.items i"),
        ("s3+x://me:pw@host/a b@c", "s3+x://<redacted>@host/a b@c"),
        ("https://host/a?b=c@d", "https://host/a?b=c@d"),
    ):
        assert redact(text) == shown
