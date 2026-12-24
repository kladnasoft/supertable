"""The clients made through Redis Sentinel: TLS, the Sentinels' password, and no other server.

Two modules make a Redis client, ``redis_connector`` (catalog, writer, locks)
and ``redis_infra`` (tokens, users, audit).  With Sentinel on:

* ``SUPERTABLE_REDIS_SSL`` was dropped, so the password and all catalog traffic
  went over the wire in clear;
* a Sentinel without a password refused the Redis password it was sent, and no
  setting could say that it has none;
* ``redis_infra`` sent the Sentinels the user name of the Redis servers;
* when the Sentinels did not answer for a few seconds at the start,
  ``redis_infra`` went to ``SUPERTABLE_REDIS_HOST`` for the life of the process,
  another server than the catalog's.

The servers here speak just enough of the protocol over a real socket and keep
the first bytes and the commands of every connection.
"""
from __future__ import annotations

import dataclasses
import importlib
import logging
import re
import socket
import sys
import threading

import pytest
import redis

import supertable.config.settings as cfg
import supertable.redis_connector as rc
from supertable import redis_catalog

NO_PASSWORD_SET = (b"-ERR AUTH <password> called without any password configured for the default user. "
                   b"Are you sure your configuration is correct?\r\n")


def _bulk(value) -> bytes:
    value = str(value).encode()
    return b"$%d\r\n%s\r\n" % (len(value), value)


class _Server:
    """A Redis server, or a Sentinel when it is given the *master* it names."""

    def __init__(self, password=None, master=None, port=0):
        self.password, self.master = password, master
        self.first_bytes, self.logins, self.commands = [], [], []
        self._listener = socket.create_server(("127.0.0.1", port))
        self.port = self._listener.getsockname()[1]
        self._open = []
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def _accept(self):
        while True:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            self._open.append(connection)
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection):
        read, known, first = b"", self.password is None, True
        try:
            while True:
                received = connection.recv(65536)
                if not received:
                    return
                if first:
                    self.first_bytes.append(received[:1])
                    first = False
                if received[:1] == b"\x16":     # a TLS ClientHello: enough to know
                    connection.close()
                    return
                read += received
                while True:
                    head = re.match(rb"\*(\d+)\r\n", read)
                    if head is None:
                        break
                    parts = re.match(rb"\*\d+\r\n" + rb"\$\d+\r\n([^\r]*)\r\n" * int(head.group(1)), read)
                    if parts is None:
                        break
                    read = read[parts.end():]
                    known = self._answer(connection, [p.decode() for p in parts.groups()], known)
        except OSError:
            pass

    def _answer(self, connection, command, known):
        name = command[0].upper()
        if name == "AUTH":
            self.logins.append(tuple(command[1:]))
            if self.password is None:
                connection.sendall(NO_PASSWORD_SET)
            elif command[-1] == self.password and (self.master is None or len(command) == 2):
                known = True
                connection.sendall(b"+OK\r\n")
            else:
                connection.sendall(b"-WRONGPASS invalid username-password pair or user is disabled.\r\n")
            return known
        if not known:
            connection.sendall(b"-NOAUTH Authentication required.\r\n")
            return known
        self.commands.append(name)
        if name == "SENTINEL":
            state = ["name", "mymaster", "ip", "127.0.0.1", "port", self.master.port, "flags", "master",
                     "num-other-sentinels", 2, "quorum", 2]
            connection.sendall(b"*1\r\n*%d\r\n" % len(state) + b"".join(map(_bulk, state)))
        elif name == "PING":
            connection.sendall(b"+PONG\r\n")
        elif name == "GET":
            connection.sendall(_bulk(f"from {self.port}"))
        else:
            connection.sendall(b"+OK\r\n")
        return known

    def close(self):
        try:
            self._listener.shutdown(socket.SHUT_RDWR)       # wakes the accept
        except OSError:
            pass
        self._listener.close()
        for connection in self._open:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            connection.close()
        self._thread.join(timeout=2)


@pytest.fixture
def servers():
    made = []

    def make(**options):
        made.append(_Server(**options))
        return made[-1]

    yield make
    for server in made:
        server.close()


@pytest.fixture
def configure(monkeypatch):
    """Both modules under these settings; returns (connector client maker, redis_infra importer)."""
    name = "supertable.redis_infra"
    previous = sys.modules.pop(name, None)

    def use(**over):
        settings = dataclasses.replace(cfg.settings, **{**dict(
            SUPERTABLE_ORGANIZATION="acme", SUPERTABLE_SUPERUSER_TOKEN="t", SUPERTABLE_LOGIN_MASK=1,
            SUPERTABLE_REDIS_URL="", SUPERTABLE_REDIS_HOST="127.0.0.1", SUPERTABLE_REDIS_PORT=1,
            SUPERTABLE_REDIS_DB=0, SUPERTABLE_REDIS_TIMEOUT=0.5, SUPERTABLE_REDIS_USERNAME="",
            SUPERTABLE_REDIS_PASSWORD="pw", SUPERTABLE_REDIS_SSL=False, SUPERTABLE_REDIS_SENTINEL=True,
            SUPERTABLE_REDIS_SENTINEL_MASTER="mymaster", SUPERTABLE_REDIS_SENTINEL_PASSWORD="",
            SUPERTABLE_REDIS_SENTINEL_STRICT="",
        ), **over})
        monkeypatch.setattr(cfg, "settings", settings)
        monkeypatch.setattr(rc, "settings", settings)

    monkeypatch.setattr(rc, "_CLIENT_CACHE", {})
    # Some RBAC tests leave a stand-in there for the rest of the process.
    monkeypatch.setattr(redis_catalog, "RedisConnector", rc.RedisConnector)
    yield use
    sys.modules.pop(name, None)
    if previous is not None:
        sys.modules[name] = previous


def _connector():
    return rc.create_redis_client()


def _infra():
    return importlib.import_module("supertable.redis_infra").redis_client


CLIENTS = pytest.mark.parametrize("client", [_connector, _infra], ids=["redis_connector", "redis_infra"])


# --------------------------------------------------------------------------- #
# TLS
# --------------------------------------------------------------------------- #

@CLIENTS
@pytest.mark.parametrize("over", [
    {"SUPERTABLE_REDIS_SSL": True},
    {"SUPERTABLE_REDIS_URL": "rediss://127.0.0.1:1/0"},
], ids=["setting", "url"])
def test_with_tls_on_nothing_is_sent_to_a_sentinel_in_clear(servers, configure, client, over):
    sentinel = servers(password="pw", master=servers(password="pw"))
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{sentinel.port}", **over)
    with pytest.raises(redis.ConnectionError):
        client().ping()                     # this server has no certificate to show
    assert sentinel.first_bytes and set(sentinel.first_bytes) == {b"\x16"}
    assert sentinel.logins == []


@CLIENTS
@pytest.mark.parametrize("ssl", [True, False])
def test_the_master_is_connected_to_as_the_sentinels_are(servers, configure, client, ssl):
    sentinel = servers(password="pw", master=servers(password="pw"))
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{sentinel.port}", SUPERTABLE_REDIS_SSL=ssl)
    try:
        pool = client().connection_pool
    except redis.ConnectionError:           # the connector asks for the master at once
        pool = rc.sentinel_master_client(
            [("127.0.0.1", sentinel.port)], "mymaster", db=0, timeout=0.5, username=None, password="pw",
            sentinel_password="pw", use_ssl=rc.RedisOptions().use_ssl).connection_pool
    encrypted = redis.connection.SSLConnection
    assert issubclass(pool.connection_class, encrypted) is ssl
    for node in pool.sentinel_manager.sentinels:
        assert issubclass(node.connection_pool.connection_class, encrypted) is ssl


# --------------------------------------------------------------------------- #
# The Sentinels' password
# --------------------------------------------------------------------------- #

@CLIENTS
@pytest.mark.parametrize("sentinel_password", ["", "pw"], ids=["not set", "set"])
def test_sentinels_without_a_password_are_used_without_one(servers, configure, client, sentinel_password):
    master = servers(password="pw")
    sentinel = servers(password=None, master=master)
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{sentinel.port}",
              SUPERTABLE_REDIS_SENTINEL_PASSWORD=sentinel_password)
    built = client()
    assert built.get("x") == f"from {master.port}"
    assert set(master.logins) == {("pw",)}
    # Asked for the master again, the Sentinel is not sent the password again.
    logins = len(sentinel.logins)
    built.connection_pool.disconnect()
    for node in built.connection_pool.sentinel_manager.sentinels:
        node.connection_pool.disconnect()
    assert built.get("x") == f"from {master.port}"
    assert len(sentinel.logins) == logins


def test_each_sentinel_is_asked_with_or_without_a_password_as_it_wants(servers, configure):
    master = servers(password="pw")
    without, with_one = servers(password=None, master=master), servers(password="pw", master=master)
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{without.port},127.0.0.1:{with_one.port}")
    built = _connector()
    without.close()
    built.connection_pool.disconnect()
    assert built.get("x") == f"from {master.port}"
    assert with_one.logins == [("pw",)]


@CLIENTS
def test_a_wrong_sentinel_password_is_still_refused(servers, configure, client):
    sentinel = servers(password="other", master=servers(password="pw"))
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{sentinel.port}")
    with pytest.raises(redis.ConnectionError, match="invalid username-password pair"):
        client().ping()
    assert sentinel.commands == []


@CLIENTS
def test_the_user_name_of_the_redis_servers_is_not_sent_to_the_sentinels(servers, configure, client):
    master = servers(password="pw")
    sentinel = servers(password="pw", master=master)
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{sentinel.port}", SUPERTABLE_REDIS_USERNAME="app")
    assert client().get("x") == f"from {master.port}"
    assert set(master.logins) == {("app", "pw")}
    assert set(sentinel.logins) == {("pw",)}


# --------------------------------------------------------------------------- #
# Sentinels that do not answer at the start
# --------------------------------------------------------------------------- #

def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        return listener.getsockname()[1]


def test_infra_waits_for_the_sentinels_and_never_takes_the_direct_host(servers, configure, caplog):
    from supertable.redis_catalog import RedisCatalog

    master, other = servers(password="pw"), servers(password="pw")
    port = _free_port()
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{port}", SUPERTABLE_REDIS_PORT=other.port)
    with caplog.at_level(logging.ERROR, logger="supertable.redis_infra"):
        infra = importlib.import_module("supertable.redis_infra")
    assert "Redis Sentinel is unavailable" in caplog.text
    assert type(infra.catalog) is RedisCatalog
    for client in (infra.redis_client, infra.catalog.r):
        with pytest.raises(redis.ConnectionError):
            client.get("x")

    servers(password="pw", master=master, port=port)        # the Sentinel is back
    assert infra.redis_client.get("x") == f"from {master.port}"
    assert infra.catalog.r.get("x") == f"from {master.port}"
    assert other.first_bytes == []


def test_infra_raises_at_once_where_strict_is_asked_for(configure):
    configure(SUPERTABLE_REDIS_SENTINELS=f"127.0.0.1:{_free_port()}", SUPERTABLE_REDIS_SENTINEL_STRICT="true")
    with pytest.raises(redis.ConnectionError):
        importlib.import_module("supertable.redis_infra")


def test_infra_does_not_hide_a_redis_in_cluster_mode(configure, monkeypatch):
    # The catalog cannot work on it; a stand-in catalog in its place said nothing.
    configure(SUPERTABLE_REDIS_SENTINEL=False)
    monkeypatch.setattr(redis.Redis, "info", lambda self, section=None: {"cluster_enabled": 1})
    with pytest.raises(rc.RedisClusterModeError):
        importlib.import_module("supertable.redis_infra")
