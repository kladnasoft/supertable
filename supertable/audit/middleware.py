# route: supertable.audit.middleware
"""
FastAPI middleware for automatic audit event emission.

Captures:
  - Authentication failures (401 responses)
  - Authorization denials (403 responses)
  - Server errors (500+ responses → severity: critical)
  - Service identification (api / webui / mcp)

Does NOT capture:
  - Successful 200 responses for read endpoints (too noisy — handled
    explicitly by endpoint handlers when AUDIT_LOG_READS is enabled)
  - Health checks (/healthz, /health)

Action-specific events (query execution, RBAC changes, etc.) are emitted
by endpoint handlers, not by this middleware. The middleware provides a
safety net for auth/error events that might not have explicit audit calls.

Compliance: DORA Art. 10 (detection), SOC 2 CC6.1 (access logging).
"""
from __future__ import annotations

import logging
import time
from typing import Optional

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from supertable.utils.diagnostic_redaction import MAX_CLIENT_IP, loggable_path

logger = logging.getLogger(__name__)

# Paths excluded from audit logging (health probes are noise)
_EXCLUDED_PATHS = frozenset({
    "/healthz",
    "/health",
    "/favicon.ico",
    "/static",
})


def _is_excluded(path: str) -> bool:
    """Check if a path should be excluded from audit logging."""
    if path in _EXCLUDED_PATHS:
        return True
    if path.startswith("/static/"):
        return True
    return False


def _short_path(request: Request) -> str:
    """The URL path, cut: an anonymous client chooses it, and every refused
    request leaves it in the audit log."""
    return loggable_path(request.url.path)


def _client_host(request: Request) -> str:
    """The address of the client, cut: behind a proxy the server takes it over
    from ``X-Forwarded-For``, where a client can write anything."""
    return str(request.client.host or "")[:MAX_CLIENT_IP] if request.client else ""


def _extract_org(request: Request) -> str:
    """Best-effort extraction of organization from request context.

    Uses the authenticated request state, then the configured organization
    for single-tenant deployments. Caller-controlled query parameters are
    deliberately not tenant identity sources.
    """
    state = getattr(request, "state", None)
    if state:
        org = getattr(state, "session_org", None)
        if org:
            return str(org)

    try:
        from supertable.config.settings import settings
        return settings.SUPERTABLE_ORGANIZATION or ""
    except Exception:
        return ""


def _report_lost(event: str, status: int, error: Exception) -> None:
    """The request goes on without its audit event, and the log says so, in
    the words ``emit`` uses for an event it could not take."""
    logger.error("[audit] event not recorded: %s — event: %s of an HTTP %s answer", error, event, status)


class AuditMiddleware(BaseHTTPMiddleware):
    """Automatic audit logging for HTTP request/response pairs.

    Install after RequestLoggingMiddleware (so correlation_id is set).

    Usage:
        from supertable.audit.middleware import AuditMiddleware
        app.add_middleware(AuditMiddleware, server="api")
    """

    def __init__(self, app, server: str = "api"):
        super().__init__(app)
        self._server = server

    async def dispatch(self, request: Request, call_next) -> Response:
        path = request.url.path

        if _is_excluded(path):
            return await call_next(request)

        start_ms = int(time.time() * 1000)
        response: Optional[Response] = None

        try:
            response = await call_next(request)
        except Exception as exc:
            # Unhandled exception — log as critical
            self._emit_error_event(request, 500, str(exc), start_ms)
            raise

        status = response.status_code if response else 500

        if status == 401:
            self._emit_auth_event(request, status, start_ms)
        elif status == 403:
            self._emit_authz_event(request, status, start_ms)
        elif status >= 500:
            response.body_iterator = self._audit_error_body(
                response.body_iterator, request, status, start_ms,
            )

        return response

    async def _audit_error_body(self, body_iterator, request: Request, status: int, start_ms: int):
        captured = bytearray()
        truncated = False
        try:
            async for chunk in body_iterator:
                raw = chunk if isinstance(chunk, bytes) else (
                    chunk.encode("utf-8") if isinstance(chunk, str) else bytes(chunk)
                )
                remaining = 500 - len(captured)
                if remaining > 0:
                    captured.extend(raw[:remaining])
                if len(raw) > remaining:
                    truncated = True
                yield chunk
        except BaseException as exc:
            detail = captured.decode("utf-8", errors="replace")
            if str(exc):
                detail = f"{detail} {type(exc).__name__}: {exc}".strip()[:500]
            self._emit_error_event(request, status, detail, start_ms)
            raise

        error_msg = ""
        body_bytes = bytes(captured)
        if not truncated:
            import json as _json
            try:
                body_json = _json.loads(body_bytes)
                error_msg = str(body_json.get("detail", ""))[:500]
            except (ValueError, AttributeError):
                error_msg = body_bytes.decode("utf-8", errors="replace")
        else:
            error_msg = body_bytes.decode("utf-8", errors="replace")
        self._emit_error_event(request, status, error_msg, start_ms)

    def _emit_auth_event(self, request: Request, status: int, start_ms: int) -> None:
        """Emit authentication failure event."""
        try:
            from supertable.audit import emit, EventCategory, Actions, Severity, Outcome, make_detail

            org = _extract_org(request)
            if not org:
                return

            emit(
                category=EventCategory.AUTHENTICATION,
                action=Actions.TOKEN_AUTH_FAILURE,
                organization=org,
                actor_ip=_client_host(request),
                actor_user_agent=(request.headers.get("user-agent") or "")[:256],
                correlation_id=getattr(getattr(request, "state", None), "correlation_id", ""),
                resource_type="endpoint",
                resource_id=_short_path(request),
                detail=make_detail(
                    method=request.method,
                    path=_short_path(request),
                    status=status,
                ),
                outcome=Outcome.FAILURE,
                reason="authentication_failed",
                severity=Severity.WARNING,
                server=self._server,
            )
        except Exception as e:
            _report_lost("authentication/token_auth_failure", status, e)

    def _emit_authz_event(self, request: Request, status: int, start_ms: int) -> None:
        """Emit authorization denial event."""
        try:
            from supertable.audit import emit, EventCategory, Actions, Severity, Outcome, make_detail

            org = _extract_org(request)
            if not org:
                return

            emit(
                category=EventCategory.AUTHORIZATION,
                action=Actions.ACCESS_DENIED,
                organization=org,
                actor_ip=_client_host(request),
                actor_user_agent=(request.headers.get("user-agent") or "")[:256],
                actor_username=getattr(getattr(request, "state", None), "session_username", ""),
                actor_id=getattr(getattr(request, "state", None), "session_user_hash", ""),
                correlation_id=getattr(getattr(request, "state", None), "correlation_id", ""),
                resource_type="endpoint",
                resource_id=_short_path(request),
                detail=make_detail(
                    method=request.method,
                    path=_short_path(request),
                    status=status,
                ),
                outcome=Outcome.DENIED,
                reason="authorization_denied",
                severity=Severity.WARNING,
                server=self._server,
            )
        except Exception as e:
            _report_lost("authorization/access_denied", status, e)

    def _emit_error_event(self, request: Request, status: int, error_msg: str, start_ms: int) -> None:
        """Emit server error event."""
        try:
            from supertable.audit import emit, EventCategory, Actions, Severity, Outcome, make_detail

            org = _extract_org(request)
            if not org:
                return

            duration_ms = int(time.time() * 1000) - start_ms

            emit(
                category=EventCategory.SYSTEM,
                action=Actions.HEALTH_CHECK_FAILURE,
                organization=org,
                actor_ip=_client_host(request),
                actor_user_agent=(request.headers.get("user-agent") or "")[:256],
                actor_username=getattr(getattr(request, "state", None), "session_username", ""),
                correlation_id=getattr(getattr(request, "state", None), "correlation_id", ""),
                resource_type="endpoint",
                resource_id=_short_path(request),
                detail=make_detail(
                    method=request.method,
                    path=_short_path(request),
                    status=status,
                    error=error_msg[:500] if error_msg else "",
                    duration_ms=duration_ms,
                ),
                outcome=Outcome.FAILURE,
                reason=f"server_error_{status}",
                severity=Severity.CRITICAL,
                server=self._server,
            )
        except Exception as e:
            _report_lost("system/health_check_failure", status, e)
