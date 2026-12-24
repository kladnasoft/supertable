from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from .test_integrity_regressions import _load_middleware


@pytest.fixture
def middleware_env(monkeypatch):
    module = _load_middleware(monkeypatch)
    import supertable.audit as audit_package
    emitted = []
    monkeypatch.setattr(audit_package, "emit", lambda **kwargs: emitted.append(kwargs))
    return module, emitted


def _request():
    return SimpleNamespace(
        url=SimpleNamespace(path="/streaming-error"),
        method="GET",
        state=SimpleNamespace(
            session_org="authenticated_org",
            session_username="alice",
            correlation_id="correlation",
        ),
        query_params={},
        client=None,
        headers={},
    )


def _response(chunks, status=500):
    class Response:
        status_code = status

        def __init__(self):
            self.body_iterator = self._iterate()

        async def _iterate(self):
            for chunk in chunks:
                if isinstance(chunk, BaseException):
                    raise chunk
                yield chunk

    return Response()


def _run_dispatch(module, response):
    async def exercise():
        async def call_next(request):
            return response

        middleware = module.AuditMiddleware(object())
        return await middleware.dispatch(_request(), call_next)

    return asyncio.run(exercise())


def _error_text(emitted):
    assert len(emitted) == 1
    return json.loads(emitted[0]["detail"])["error"]


def test_split_json_error_is_parsed_without_coalescing_the_response(middleware_env):
    module, emitted = middleware_env
    chunks = [b'{"detail":"', b'broken', b'"}']
    response = _run_dispatch(module, _response(chunks))

    async def consume():
        return [chunk async for chunk in response.body_iterator]

    assert asyncio.run(consume()) == chunks
    assert _error_text(emitted) == "broken"


def test_large_chunked_response_is_passed_through_with_only_500_bytes_captured(middleware_env):
    module, emitted = middleware_env
    chunks = [b"a" * 600, b"b" * 600, "tail"]
    response = _run_dispatch(module, _response(chunks, status=502))

    async def consume():
        return [chunk async for chunk in response.body_iterator]

    received = asyncio.run(consume())
    assert received == chunks
    assert isinstance(received[2], str)
    assert _error_text(emitted) == "a" * 500


def test_first_chunk_is_sent_before_the_next_chunk_is_available(middleware_env):
    module, emitted = middleware_env

    async def exercise():
        first_sent = asyncio.Event()
        release_second = asyncio.Event()

        async def body():
            first_sent.set()
            yield b"first"
            await release_second.wait()
            yield b"second"

        response = SimpleNamespace(status_code=500, body_iterator=body())

        async def call_next(request):
            return response

        middleware = module.AuditMiddleware(object())
        returned = await middleware.dispatch(_request(), call_next)
        assert not first_sent.is_set()

        iterator = returned.body_iterator
        first = await iterator.__anext__()
        assert first == b"first"
        assert emitted == []

        pending = asyncio.create_task(iterator.__anext__())
        await asyncio.sleep(0.01)
        assert not pending.done()
        release_second.set()
        assert await pending == b"second"
        with pytest.raises(StopAsyncIteration):
            await iterator.__anext__()

    asyncio.run(exercise())
    assert len(emitted) == 1


def test_iterator_exception_is_audited_and_propagated(middleware_env):
    module, emitted = middleware_env
    response = _run_dispatch(module, _response([b"partial", RuntimeError("stream failed")]))

    async def consume():
        return [chunk async for chunk in response.body_iterator]

    with pytest.raises(RuntimeError, match="stream failed"):
        asyncio.run(consume())
    text = _error_text(emitted)
    assert "partial" in text
    assert "RuntimeError: stream failed" in text


def test_early_close_emits_the_partial_error_event(middleware_env):
    module, emitted = middleware_env

    async def exercise():
        async def body():
            while True:
                yield b"open"

        response = SimpleNamespace(status_code=500, body_iterator=body())

        async def call_next(request):
            return response

        middleware = module.AuditMiddleware(object())
        returned = await middleware.dispatch(_request(), call_next)
        iterator = returned.body_iterator
        assert await iterator.__anext__() == b"open"
        await iterator.aclose()

    asyncio.run(exercise())
    assert "open" in _error_text(emitted)


@pytest.mark.parametrize("status", [401, 403, 500])
def test_a_long_path_is_cut_in_the_event_of_a_refused_request(middleware_env, status):
    module, emitted = middleware_env
    request = _request()
    request.url.path = "/" + "p" * 60_000
    request.client = SimpleNamespace(host="9" * 60_000)  # from X-Forwarded-For

    async def exercise():
        async def call_next(_request):
            return _response([b"no"], status=status)

        response = await module.AuditMiddleware(object()).dispatch(request, call_next)
        return [chunk async for chunk in response.body_iterator]

    assert asyncio.run(exercise()) == [b"no"]

    assert len(emitted) == 1
    assert len(emitted[0]["resource_id"]) < 1100
    assert len(json.dumps(emitted[0])) < 3000


@pytest.mark.parametrize("status,event", [
    (401, "authentication/token_auth_failure"),
    (403, "authorization/access_denied"),
    (500, "system/health_check_failure"),
])
def test_a_lost_event_is_an_error_in_the_log_and_the_answer_goes_out(monkeypatch, caplog, status, event):
    module = _load_middleware(monkeypatch)
    import supertable.audit as audit_package

    def refuse(**_kwargs):
        raise audit_package.AuditDeliveryError("the queue is full")

    monkeypatch.setattr(audit_package, "emit", refuse)

    with caplog.at_level("ERROR", logger=module.logger.name):
        response = _run_dispatch(module, _response([b"no"], status=status))

        async def consume():
            return [chunk async for chunk in response.body_iterator]

        assert asyncio.run(consume()) == [b"no"]

    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [(
        "ERROR",
        f"[audit] event not recorded: the queue is full — event: {event} of an HTTP {status} answer",
    )]
