# route: supertable.storage.tests.test_object_stores_over_http
"""The four object stores, with their real SDK clients, against a server here.

What is under test is what the backends send: how many requests a read of a
Parquet file takes, which keys a wiped tree loses, and whose connection a
request goes out on after a fork.  None of that shows through a mocked client.

The server speaks as much of S3, Azure Blob and GCS as these reads, listings
and deletes need, over one flat ``{key: bytes}``.
"""

from __future__ import annotations

import dataclasses
import io
import json
import os
import re
import select
import signal
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest import mock
from urllib.parse import parse_qs, quote, unquote, urlparse
from xml.sax.saxutils import escape

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from minio.error import S3Error

from supertable import processing
from supertable.storage import azure_storage, gcp_storage, minio_storage, s3_storage, storage_factory
from supertable.storage.azure_storage import AzureBlobStorage
from supertable.storage.gcp_storage import GCSStorage
from supertable.storage.minio_storage import MinioStorage
from supertable.storage.s3_storage import S3Storage
from supertable.storage.storage_interface import before_change

BUCKET = "lake"
STAMP = "Thu, 24 Dec 2026 00:00:00 GMT"
ISO = "2026-12-24T00:00:00.000Z"


class _Store(ThreadingHTTPServer):
    """One bucket.  ``requests`` holds (method, key, range, client port)."""

    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.objects = {}
        self.folders = set()      # Azure, hierarchical namespace: listed, no blobs
        self.hide_below_objects = False   # as MinIO does: "a" is there, "a/b" is not listed
        self.requests = []
        self.connections = 0

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"

    def sent(self):
        """What was asked of objects since the last call, listings left out."""
        seen, self.requests = [r for r in self.requests if r[1]], []
        return seen

    def listed(self, prefix):
        keys = sorted(k for k in (*self.objects, *self.folders) if k.startswith(prefix))
        if self.hide_below_objects:
            keys = [k for k in keys if not any(k.startswith(o + "/") for o in self.objects)]
        return keys


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def setup(self):
        super().setup()
        self.server.connections += 1

    def log_message(self, *_args):
        pass

    def _answer(self, status, body=b"", kind="application/octet-stream", length=None, **headers):
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body) if length is None else length))
        for name, value in headers.items():
            self.send_header(name if "-" in name else name.replace("_", "-"), value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _handle(self):
        store = self.server
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        gcs = re.fullmatch(r"(?:/download)?/storage/v1/b/([^/]+)(?:/o(?:/(.+))?)?", url.path)
        if gcs:
            key = unquote(gcs.group(2) or "")
        else:
            # /lake/<key> for S3 and MinIO, /account/lake/<key> for Azure.
            path = url.path[len("/account"):] if url.path.startswith("/account/") else url.path
            key = unquote(path[len(f"/{BUCKET}/"):])
        asked = self.headers.get("x-ms-range") or self.headers.get("Range")
        store.requests.append((self.command, key, asked, self.client_address[1]))

        if not key:
            return self._listing(query, bool(gcs))
        if key in store.folders:
            # A folder answers for a blob, and is not deleted while it holds something.
            if self.command != "DELETE":
                return self._answer(200, **{"x-ms-meta-hdi_isfolder": "true"})
            if any(k.startswith(key + "/") for k in (*store.objects, *store.folders)):
                return self._answer(409, x_ms_error_code="DirectoryIsNotEmpty")
            store.folders.discard(key)
            return self._answer(202)
        data = store.objects.get(key)
        if self.command == "DELETE":
            store.objects.pop(key, None)
            if data is None and (gcs or url.path.startswith("/account/")):
                return self._missing(key)
            return self._answer(202 if url.path.startswith("/account/") else 204)
        if data is None:
            return self._missing(key)
        if gcs and query.get("alt") != "media":
            return self._json({"kind": "storage#object", "name": key, "bucket": BUCKET, "size": str(len(data))})
        headers = {"ETag": '"1"', "Last_Modified": STAMP, "x_ms_blob_type": "BlockBlob",
                   "x_ms_creation_time": STAMP, "Accept_Ranges": "bytes"}
        if self.command == "HEAD":
            return self._answer(200, length=len(data), **headers)
        if asked:
            start, end = re.fullmatch(r"bytes=(\d+)-(\d*)", asked).groups()
            start, end = int(start), min(int(end or len(data)), len(data) - 1)
            return self._answer(206, data[start:end + 1],
                                Content_Range=f"bytes {start}-{end}/{len(data)}", **headers)
        return self._answer(200, data, **headers)

    do_GET = do_HEAD = do_DELETE = _handle

    def _json(self, value):
        self._answer(200, json.dumps(value).encode(), "application/json")

    def _missing(self, key):
        body = f"<Error><Code>NoSuchKey</Code><Message>none</Message><Key>{escape(key)}</Key></Error>".encode()
        self._answer(404, body, "application/xml", x_ms_error_code="BlobNotFound")

    def _listing(self, query, gcs):
        store = self.server
        keys = store.listed(query.get("prefix", ""))
        limit = int(query.get("max-keys") or query.get("maxResults") or query.get("maxresults") or 1000)
        keys = keys[:limit]
        if gcs:
            return self._json({"kind": "storage#objects", "items": [
                {"name": k, "bucket": BUCKET, "size": str(len(store.objects[k]))} for k in keys]})
        if query.get("comp") == "list":
            blobs = "".join(
                f"<Blob><Name>{escape(k)}</Name><Properties><Content-Length>"
                f"{len(store.objects.get(k, b''))}</Content-Length><BlobType>BlockBlob</BlobType></Properties>"
                f"<Metadata>{'<hdi_isfolder>true</hdi_isfolder>' if k in store.folders else ''}</Metadata></Blob>"
                for k in keys)
            body = (f'<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="{BUCKET}">'
                    f"<Blobs>{blobs}</Blobs><NextMarker/></EnumerationResults>")
        elif "location" in query:
            body = '<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></LocationConstraint>'
        else:
            # Asked for or not, the keys may come URL-encoded, and say so.
            coded = query.get("encoding-type") == "url"
            contents = "".join(
                f"<Contents><Key>{escape(quote(k) if coded else k)}</Key><Size>{len(store.objects[k])}</Size>"
                f'<ETag>"1"</ETag><LastModified>{ISO}</LastModified></Contents>' for k in keys)
            body = (f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{BUCKET}</Name>'
                    f"{'<EncodingType>url</EncodingType>' if coded else ''}"
                    f"<IsTruncated>false</IsTruncated><KeyCount>{len(keys)}</KeyCount>{contents}</ListBucketResult>")
        self._answer(200, body.encode(), "application/xml")


def _s3(url, *, client=None, **options):
    storage = S3Storage(bucket_name=BUCKET, client=client, endpoint_url=url, region="us-east-1", url_style="path",
                        aws_access_key_id="test-id", aws_secret_access_key="test-key", **options)
    storage._bucket_region_checked = True
    return storage


def _s3_client(url):
    return _s3(url).client


def _minio(url, *, client=None, **options):
    storage = MinioStorage(BUCKET, client or _minio_client(url), **options)
    if client is None:   # what from_env() keeps
        storage._endpoint, storage._access_key, storage._secret_key = url, "test-id", "test-key"
        storage.region = "us-east-1"
    return storage


def _minio_client(url):
    return MinioStorage._build_client(url, "test-id", "test-key", "us-east-1")


def _azure(url, *, client=None, **options):
    storage = AzureBlobStorage(BUCKET, client or _azure_client(url), **options)
    if client is None:
        storage._connect = lambda: _azure_client(url)
    return storage


def _azure_client(url):
    from azure.storage.blob import BlobServiceClient
    return BlobServiceClient(account_url=f"{url}/account", credential="dGVzdA==")


def _gcs(url, *, client=None, **options):
    storage = GCSStorage(BUCKET, client=client or _gcs_client(url), **options)
    if client is None:
        storage._connect = lambda: _gcs_client(url)
    return storage


def _gcs_client(url):
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage as gcs
    return gcs.Client(project="test", credentials=AnonymousCredentials(), client_options={"api_endpoint": url})


BACKENDS = {"S3": (_s3, _s3_client), "MINIO": (_minio, _minio_client),
            "AZURE": (_azure, _azure_client), "GCS": (_gcs, _gcs_client)}


@pytest.fixture
def store(monkeypatch):
    for name in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)
    # test_storage.py puts doubles of these two in place when it is collected.
    monkeypatch.setattr(minio_storage, "S3Error", S3Error)
    monkeypatch.setattr(s3_storage, "ClientError", ClientError)
    server = _Store()
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
    thread.join(5)


@pytest.fixture(params=sorted(BACKENDS))
def backend(request):
    return request.param


# ---------------------------------------------------------------------------
# Requests per Parquet file
# ---------------------------------------------------------------------------

def _wide_file(rows, columns=40, *, plain=False):
    """A table of *columns* columns and the file it is stored in."""
    table = pa.table({f"c{i}": pa.array([(r * 7919 + i) % 1000003 for r in range(rows)], pa.int64())
                      for i in range(columns)})
    sink = io.BytesIO()
    pq.write_table(table, sink, use_dictionary=False, compression="NONE" if plain else "ZSTD")
    return table, sink.getvalue()


def test_a_file_wanted_whole_takes_one_request(store, backend):
    """A merge reads its files whole: one request for each of 40 columns, one
    after another and under the table's lock, was 43 a file."""
    table, raw = _wide_file(100)
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)

    assert storage.read_parquet("t/a.parquet").equals(table)
    assert len(store.sent()) == 1


def test_some_columns_of_a_small_file_of_known_size_take_one_request(store, backend):
    table, raw = _wide_file(100)
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)

    read = storage.read_parquet("t/a.parquet", columns=["c3", "c30"], size=len(raw))
    assert read.equals(table.select(["c3", "c30"]))
    assert len(store.sent()) == 1


def test_some_columns_of_a_small_file_of_unknown_size_take_two(store, backend):
    table, raw = _wide_file(100)
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)

    read = storage.read_parquet("t/a.parquet", columns=[f"c{i}" for i in range(0, 40, 3)])
    assert read.equals(table.select([f"c{i}" for i in range(0, 40, 3)]))
    assert len(store.sent()) == 2


def test_a_wrong_size_changes_the_requests_and_not_the_result(store, backend):
    """The size a snapshot of an older release holds may not be exact."""
    table, raw = _wide_file(100)
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)

    for size in (1, len(raw) - 1, len(raw) + 1, 1 << 40):
        assert storage.read_parquet("t/a.parquet", columns=["c3"], size=size).equals(table.select(["c3"]))


def test_few_columns_of_a_large_file_are_read_by_range(store, backend):
    table, raw = _wide_file(20_000, plain=True)
    assert len(raw) > 6_000_000
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)

    read = storage.read_parquet("t/a.parquet", columns=["c5", "c6", "c7"], size=len(raw))
    assert read.equals(table.select(["c5", "c6", "c7"]))
    sent = store.sent()
    ranges = [r[2] for r in sent if r[0] == "GET" and r[2]]
    fetched = sum(int(end) - int(start) + 1
                  for start, end in (re.fullmatch(r"bytes=(\d+)-(\d+)", r).groups() for r in ranges))
    assert fetched < len(raw) / 8
    # Its size, its footer, and the three columns, which lie side by side.
    assert len(sent) <= 4


@pytest.mark.parametrize("columns", [None, ["c3", "c30"]])
def test_the_write_path_reads_a_small_file_in_one_request(store, backend, monkeypatch, columns):
    """``_read_parquet_safe`` is what merges, drains and keyed writes read by;
    it knows a file's size from the snapshot."""
    table, raw = _wide_file(100)
    store.objects["t/a.parquet"] = raw
    storage = BACKENDS[backend][0](store.url)
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)

    frame = processing._read_parquet_safe("t/a.parquet", file_size=len(raw), columns=columns)
    assert frame.to_arrow().equals(table.select(columns) if columns else table)
    assert len(store.sent()) == 1


def test_a_backend_that_takes_no_size_is_given_none(monkeypatch):
    asked = []

    class Own:
        def read_parquet(self, path, columns=None):
            asked.append((path, columns))
            return pa.table({"a": [1]})

    monkeypatch.setattr(processing, "_get_storage", Own)
    processing._read_parquet_safe("a", file_size=100, columns=["a"])
    processing._read_parquet_safe("b", file_size=100)
    assert asked == [("a", ["a"]), ("b", None)]


def test_a_missing_file_is_missing_however_it_is_read(store, backend):
    storage = BACKENDS[backend][0](store.url)
    for options in ({}, {"columns": ["c1"]}, {"columns": ["c1"], "size": 100}):
        with pytest.raises(FileNotFoundError):
            storage.read_parquet("t/none.parquet", **options)
    with pytest.raises(FileNotFoundError):
        storage.read_bytes("t/none.parquet")


def test_a_damaged_file_is_an_error_however_it_is_read(store, backend):
    _, raw = _wide_file(100)
    storage = BACKENDS[backend][0](store.url)
    for damaged in (b"", b"no parquet", raw[:-20], raw[:200] + b"\0" * 4000 + raw[4200:]):
        store.objects["t/a.parquet"] = damaged
        for options in ({}, {"columns": ["c1"]}, {"columns": ["c1"], "size": len(damaged)}):
            with pytest.raises(RuntimeError, match="t/a.parquet"):
                storage.read_parquet("t/a.parquet", **options)


# ---------------------------------------------------------------------------
# Wiping a tree
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("prefix", ["", "tenant"])
def test_a_wiped_tree_loses_its_folder_markers(store, backend, prefix):
    """``t/`` and ``t/data/`` are empty objects many tools put there to show a
    folder.  One of them stopped the wipe of a table on MinIO half-way, and
    stayed behind elsewhere."""
    base = f"{prefix}/" if prefix else ""
    keep = {f"{base}org/lab/tables/t2/data/a.parquet", f"{base}org/lab/tables/t"[:-1] + "x"}
    for key in ("org/lab/tables/t/", "org/lab/tables/t/data/", "org/lab/tables/t/data/a.parquet",
                "org/lab/tables/t/empty/", "org/lab/tables/t/snapshots/1.json", "org/lab/tables/t/odd//name"):
        store.objects[base + key] = b"" if key.endswith("/") else b"x"
    for key in keep:
        store.objects[key] = b"x"

    storage = BACKENDS[backend][0](store.url, base_prefix=prefix)
    assert storage.delete_tree("org/lab/tables/t") == 6
    assert set(store.objects) == keep
    assert storage.delete_tree("org/lab/tables/t") == 0


@pytest.mark.parametrize("hides", [True, False])
def test_a_wiped_tree_loses_an_object_below_an_object(store, backend, hides):
    """``data`` and ``data/x`` can both be objects, and MinIO does not list the
    second while the first is there."""
    for key in ("org/t", "org/t/data", "org/t/data/x", "org/t/data/x/y"):
        store.objects[key] = b"x"
    store.hide_below_objects = hides
    storage = BACKENDS[backend][0](store.url)
    if not hides:
        assert storage.get_directory_structure("org/t") == {"data": {"x": {"y": None}}}

    assert storage.delete_tree("org/t") == 4
    assert store.objects == {}


def test_an_object_that_stays_is_not_passed_over(store, backend, monkeypatch):
    """The store says it deleted ``org/t/1``, and has it. ``org/t/2`` is gone and
    still listed, as from a listing that lags behind."""
    for i in (1, 2, 3):
        store.objects[f"org/t/{i}"] = b"x"
    storage = BACKENDS[backend][0](store.url)
    delete, listed = storage._delete_key, storage._list_keys
    monkeypatch.setattr(storage, "_delete_key", lambda key: key == "org/t/1" or delete(key))
    monkeypatch.setattr(storage, "_list_keys", lambda prefix: sorted({*listed(prefix), "org/t/2"}))
    with pytest.raises(OSError, match="org/t/1"):
        storage.delete_tree("org/t")
    monkeypatch.setattr(storage, "_delete_key", delete)
    storage.delete_tree("org/t")
    assert store.objects == {}


def test_a_wipe_asks_before_each_object_whether_it_may_go_on(store, backend):
    for i in range(5):
        store.objects[f"org/t/{i}"] = b"x"
    asked = []

    def lease_lost():
        asked.append(1)
        if len(asked) == 3:
            raise PermissionError("the lease is gone")

    storage = BACKENDS[backend][0](store.url)
    token = before_change.set(lease_lost)
    try:
        with pytest.raises(PermissionError):
            storage.delete_tree("org/t")
    finally:
        before_change.reset(token)
    assert len(store.objects) == 3


def test_azure_folders_go_after_what_they_hold(store):
    """With a hierarchical namespace the listing names folders beside blobs,
    and one that holds something cannot be deleted."""
    store.objects.update({"org/t/data/a": b"x", "org/t2/a": b"x"})
    store.folders = {"org", "org/t", "org/t/data", "org/t/data/empty", "org/t2"}
    assert _azure(store.url).delete_tree("org/t") == 1
    assert store.folders == {"org", "org/t2"} and list(store.objects) == ["org/t2/a"]


# ---------------------------------------------------------------------------
# Forks
# ---------------------------------------------------------------------------

def _in_a_child(work):
    """What *work* returns in a forked child, as text."""
    reader, writer = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(reader)
        try:
            try:
                said = str(work())
            except BaseException as e:
                said = f"{type(e).__name__}: {e}"
            os.write(writer, said.encode()[:4000])
        finally:
            os._exit(0)
    os.close(writer)
    with os.fdopen(reader, "rb") as f:
        if not select.select([f], [], [], 30)[0]:
            os.kill(pid, signal.SIGKILL)
        said = f.read().decode() or "the child said nothing"
    os.waitpid(pid, 0)
    return said


@pytest.mark.parametrize("built_by", ["the library", "the caller"])
def test_a_storage_built_before_a_fork_connects_again_in_the_child(store, backend, built_by):
    """Two processes on one socket read each other's answers."""
    make, make_client = BACKENDS[backend]
    storage = make(store.url, client=None if built_by == "the library" else make_client(store.url))
    store.objects["a"], store.objects["b"] = b"A" * 10, b"B" * 10
    assert storage.read_bytes("a") == b"A" * 10
    parents = {r[3] for r in store.sent()}

    assert _in_a_child(lambda: storage.read_bytes("b") + storage.read_bytes("a")) == str(b"B" * 10 + b"A" * 10)
    childs = {r[3] for r in store.sent()}
    assert childs and not childs & parents
    if backend != "GCS":  # whose client may leave one to the garbage collector
        assert len(childs) == 1, "the child keeps the connection it has made"

    # A child of the child, and the parent's own connection, still open.
    assert _in_a_child(lambda: _in_a_child(lambda: storage.read_bytes("b"))) == str(b"B" * 10)
    childs |= {r[3] for r in store.sent()}
    assert storage.read_bytes("a") == b"A" * 10
    assert not {r[3] for r in store.sent()} & childs


@pytest.mark.parametrize("backend, module, options", [
    ("S3", s3_storage, dict(STORAGE_ACCESS_KEY="test-id", STORAGE_SECRET_KEY="test-key")),
    ("MINIO", minio_storage, dict(STORAGE_ACCESS_KEY="test-id", STORAGE_SECRET_KEY="test-key")),
    ("AZURE", azure_storage, dict(AZURE_STORAGE_KEY="dGVzdA==")),
    ("GCS", gcp_storage, dict(GCS_BUCKET=BUCKET)),
])
def test_a_storage_built_from_the_settings_connects_again_in_the_child(store, monkeypatch, backend, module, options):
    url = f"{store.url}/account" if backend == "AZURE" else store.url
    monkeypatch.setattr(module, "settings", dataclasses.replace(
        module.settings, STORAGE_BUCKET=BUCKET, STORAGE_ENDPOINT_URL=url, STORAGE_REGION="us-east-1",
        SUPERTABLE_PREFIX="", SUPERTABLE_HOME="", GOOGLE_APPLICATION_CREDENTIALS="", GCP_SA_JSON="",
        AZURE_BLOB_ENDPOINT="", AZURE_STORAGE_CONNECTION_STRING="", **options))
    made = []
    if backend == "GCS":                       # its own credentials are not to be had here
        def client(project=None):
            made.append(os.getpid())
            return _gcs_client(store.url)
        monkeypatch.setattr(gcp_storage, "storage", SimpleNamespace(Client=client))
    cls = {"S3": S3Storage, "MINIO": MinioStorage, "AZURE": AzureBlobStorage, "GCS": GCSStorage}[backend]
    storage = cls.from_env()
    store.objects["a"] = b"A"
    assert storage.read_bytes("a") == b"A"
    parents = {r[3] for r in store.sent()}

    assert _in_a_child(lambda: (storage.read_bytes("a"), len(made))) == str((b"A", 2 if made else 0))
    assert not {r[3] for r in store.sent()} & parents


def test_a_client_can_be_patched_and_is_put_back(store, backend):
    """``storage.client`` is an attribute that programs replace in their tests."""
    storage = BACKENDS[backend][0](store.url)
    for name in {"AZURE": ("svc", "container"), "GCS": ("client", "bucket")}.get(backend, ("client",)):
        real = getattr(storage, name)
        with mock.patch.object(storage, name) as double:
            assert getattr(storage, name) is double
        assert getattr(storage, name) is real


def test_threads_of_a_child_connect_once(store, backend):
    storage = BACKENDS[backend][0](store.url)
    store.objects["a"] = b"A"
    storage.read_bytes("a")

    def work():
        name = "container" if backend == "AZURE" else "bucket" if backend == "GCS" else "client"
        seen, start = [], threading.Barrier(8)

        def look():
            start.wait(5)
            seen.append(id(getattr(storage, name)))

        threads = [threading.Thread(target=look) for _ in range(8)]
        [t.start() for t in threads]
        [t.join(5) for t in threads]
        return len(seen), len(set(seen))

    assert _in_a_child(work) == "(8, 1)"


@pytest.mark.parametrize("built", ["before the fork", "in the child"])
def test_a_child_forked_while_a_key_was_fetched_can_sign_a_url(store, built):
    """A thread of the parent may be fetching Azure's delegation key, under a
    lock, when the process forks."""
    asked, let_go = threading.Event(), threading.Event()

    def make():
        storage = _azure(store.url)
        storage._connect = lambda: AzureBlobStorage.svc.inherited(storage)
        storage.svc.get_user_delegation_key = lambda *_a: asked.set() or let_go.wait(20) and "key"
        return storage

    valid_until = datetime.now(timezone.utc)
    parents = make()
    fetching = threading.Thread(target=parents._user_delegation_key, args=(valid_until,), daemon=True)
    fetching.start()
    assert asked.wait(5)
    try:
        def work():
            signal.alarm(10)
            let_go.set()
            storage = parents if built == "before the fork" else make()
            assert storage.container          # what presign() asks for first
            return storage._user_delegation_key(valid_until)
        assert _in_a_child(work) == "key"
    finally:
        let_go.set()
        fetching.join(5)


def test_a_child_forked_while_the_factory_was_locked_can_get_a_storage():
    """The lock of the storage cache may be held by a thread that is not in the child."""
    held, let_go = threading.Event(), threading.Event()

    def hold():
        with storage_factory._CACHE_LOCK:
            held.set()
            let_go.wait(20)

    holder = threading.Thread(target=hold, daemon=True)
    holder.start()
    assert held.wait(5)
    try:
        assert _in_a_child(lambda: storage_factory._CACHE_LOCK.acquire(timeout=5)) == "True"
    finally:
        let_go.set()
        holder.join(5)
