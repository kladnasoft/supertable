# route: supertable.engine.tests.test_duckdb_reads_the_store_over_tls_where_its_endpoint_says_so
"""DuckDB reads an object store by the transport the storage client writes it by.

The endpoint's scheme was dropped and TLS taken from STORAGE_USE_SSL, false
where nobody had set it: an https store, and AWS, were written over TLS and
read in clear, the session token and the data with it.
"""

from __future__ import annotations

import dataclasses
import socket
import threading
from types import SimpleNamespace

import duckdb
import pytest

from supertable.config.settings import _build_settings, settings as real_settings
from supertable.engine import data_estimator, engine_common as ec

FILES = ["s3://bucket/t/part-0.parquet"]


@pytest.fixture(autouse=True)
def _cold_cache(monkeypatch):
    for name in ("STORAGE_USE_SSL", "STORAGE_ENDPOINT_URL", "SUPERTABLE_DUCKDB_CA_CERT_FILE",
                 "AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "SSL_CERT_FILE"):
        monkeypatch.delenv(name, raising=False)
    ec.reset_httpfs_configuration()
    yield
    ec.reset_httpfs_configuration()


def _use(monkeypatch, **overrides):
    values = dict(STORAGE_TYPE="S3", STORAGE_ENDPOINT_URL="", STORAGE_USE_SSL=None,
                  SUPERTABLE_DUCKDB_CA_CERT_FILE="", STORAGE_ACCESS_KEY="test-id", STORAGE_SECRET_KEY="test-key",
                  STORAGE_SESSION_TOKEN="test-token", STORAGE_REGION="us-east-1", STORAGE_FORCE_PATH_STYLE=True)
    replaced = dataclasses.replace(real_settings, **{**values, **overrides})
    monkeypatch.setattr(ec, "settings", replaced)
    monkeypatch.setattr(data_estimator, "settings", replaced)
    return replaced


def _secret_uses_ssl(con):
    (secret,) = con.execute("SELECT secret_string FROM duckdb_secrets() WHERE name = ?",
                            [ec._S3_SECRET_NAME]).fetchone()
    return dict(part.split("=", 1) for part in secret.split(";"))["use_ssl"]


CASES = [
    ("https://store.example:9000", None, True),
    ("HTTPS://store.example", None, True),
    ("http://minio:9000", None, False),          # a store in a private network, as before
    ("HTTP://minio:9000", None, False),
    ("", None, True),                            # AWS
    ("store.example:9000", None, True),          # what S3Storage makes of it
    ("https://store.example", False, False),     # set: it wins
    ("http://minio:9000", True, True),
    ("", False, False),
    ("store.example:9000", False, False),
]


@pytest.mark.parametrize("endpoint, use_ssl, over_tls", CASES)
def test_tls_follows_the_endpoint_unless_it_is_set(monkeypatch, duckdb_con, endpoint, use_ssl, over_tls):
    _use(monkeypatch, STORAGE_ENDPOINT_URL=endpoint, STORAGE_USE_SSL=use_ssl)
    ec.configure_httpfs_and_s3(duckdb_con, FILES)
    assert _secret_uses_ssl(duckdb_con) == str(over_tls).lower()
    assert ec.detect_ssl() is over_tls


@pytest.mark.parametrize("raw, value", [(None, None), ("", None), ("true", True), ("0", False)])
def test_the_variable_can_be_left_unset(monkeypatch, raw, value):
    if raw is not None:
        monkeypatch.setenv("STORAGE_USE_SSL", raw)
    assert _build_settings().STORAGE_USE_SSL is value


@pytest.mark.parametrize("endpoint, use_ssl, over_tls", CASES)
def test_a_url_made_of_the_endpoint_has_the_same_scheme(monkeypatch, endpoint, use_ssl, over_tls):
    _use(monkeypatch, STORAGE_ENDPOINT_URL=endpoint, STORAGE_USE_SSL=use_ssl)
    estimator = data_estimator.DataEstimator.__new__(data_estimator.DataEstimator)
    estimator.storage = SimpleNamespace()         # a backend that does not say
    assert estimator._detect_ssl() is over_tls


def test_nothing_goes_out_in_clear_to_an_https_store(monkeypatch, duckdb_con):
    """What DuckDB puts on the wire: the first bytes, taken by a listener here."""
    listener = socket.create_server(("127.0.0.1", 0))
    first = []

    def take():
        try:
            while True:
                connection, _ = listener.accept()
                with connection:
                    connection.settimeout(5)
                    first.append(connection.recv(4096))
        except OSError:
            pass

    thread = threading.Thread(target=take, daemon=True)
    thread.start()
    try:
        _use(monkeypatch, STORAGE_ENDPOINT_URL=f"https://127.0.0.1:{listener.getsockname()[1]}")
        ec.configure_httpfs_and_s3(duckdb_con, FILES)
        duckdb_con.execute("SET http_retries = 0")
        with pytest.raises(duckdb.Error):
            duckdb_con.execute(f"SELECT * FROM read_parquet({FILES})").fetchall()
    finally:
        listener.shutdown(socket.SHUT_RDWR)
        listener.close()
        thread.join(5)
    assert first and all(sent[:1] == b"\x16" for sent in first)       # a TLS handshake
    assert not any(b"test-token" in sent or b"HTTP/1.1" in sent for sent in first)


@pytest.mark.parametrize("endpoint, use_ssl, said", [
    ("https://store.example", False, "in clear"),
    ("", False, "in clear"),
    ("http://minio:9000", True, "over https"),
    ("https://store.example", None, None),
    ("https://store.example", True, None),
    ("http://minio:9000", False, None),
])
def test_a_value_that_contradicts_the_endpoint_is_said(monkeypatch, duckdb_con, endpoint, use_ssl, said):
    _use(monkeypatch, STORAGE_ENDPOINT_URL=endpoint, STORAGE_USE_SSL=use_ssl)
    warnings = []
    monkeypatch.setattr(ec.logger, "warning", lambda message, *_a, **_k: warnings.append(message))
    ec.configure_httpfs_and_s3(duckdb_con, FILES)
    about = [w for w in warnings if "STORAGE_USE_SSL" in w]
    assert len(about) == (1 if said else 0)
    assert not said or said in about[0]


# ---------------------------------------------------------------------------
# Certificate authorities
# ---------------------------------------------------------------------------

def _ca_file(con):
    return con.execute("SELECT current_setting('ca_cert_file')").fetchone()[0]


@pytest.mark.parametrize("storage_type, variables, used", [
    ("S3", {"AWS_CA_BUNDLE": "a.pem", "REQUESTS_CA_BUNDLE": "b.pem", "SSL_CERT_FILE": "c.pem"}, "a.pem"),
    ("S3", {"REQUESTS_CA_BUNDLE": "b.pem", "SSL_CERT_FILE": "c.pem"}, "b.pem"),
    ("S3", {"SSL_CERT_FILE": "c.pem"}, ""),
    ("MINIO", {"AWS_CA_BUNDLE": "a.pem", "SSL_CERT_FILE": "c.pem"}, "c.pem"),
    ("MINIO", {}, ""),
    ("MINIO", {"SSL_CERT_FILE": "not there.pem"}, ""),
    ("GCP", {"SSL_CERT_FILE": "c.pem"}, ""),
])
def test_duckdb_trusts_what_the_storage_client_trusts(monkeypatch, duckdb_con, tmp_path, storage_type, variables, used):
    for name in ("a.pem", "b.pem", "c.pem"):
        (tmp_path / name).write_text("")
    for variable, name in variables.items():
        monkeypatch.setenv(variable, str(tmp_path / name))
    _use(monkeypatch, STORAGE_TYPE=storage_type)
    ec.configure_httpfs_and_s3(duckdb_con, FILES)
    assert _ca_file(duckdb_con) == (str(tmp_path / used) if used else "")


def test_the_setting_wins_and_a_change_is_applied(monkeypatch, duckdb_con, tmp_path):
    for name in ("client.pem", "it's own.pem"):
        (tmp_path / name).write_text("")
    monkeypatch.setenv("AWS_CA_BUNDLE", str(tmp_path / "client.pem"))
    _use(monkeypatch, SUPERTABLE_DUCKDB_CA_CERT_FILE=str(tmp_path / "it's own.pem"))
    ec.configure_httpfs_and_s3(duckdb_con, FILES)
    assert _ca_file(duckdb_con) == str(tmp_path / "it's own.pem")
    _use(monkeypatch)
    ec.configure_httpfs_and_s3(duckdb_con, FILES)
    assert _ca_file(duckdb_con) == str(tmp_path / "client.pem")


def test_a_named_file_that_is_not_there_is_an_error(monkeypatch, duckdb_con, tmp_path):
    _use(monkeypatch, SUPERTABLE_DUCKDB_CA_CERT_FILE=str(tmp_path / "gone.pem"))
    with pytest.raises(RuntimeError, match="SUPERTABLE_DUCKDB_CA_CERT_FILE"):
        ec.configure_httpfs_and_s3(duckdb_con, FILES)
