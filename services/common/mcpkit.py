"""Khung chung cho 3 MCP server (streamable HTTP tại /mcp).

- Lớp HTTP: thiếu/sai JWT -> 401 (trước khi tới MCP).
- Lớp tool: mỗi tool tự kiểm role theo TOOL_ROLES -> "403 TỪ CHỐI" (không tin backend đã kiểm).
- /health, /metrics (Prometheus).
"""
import json
import logging
import os

from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route

from common import auth

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
CALLS = Counter("day28_mcp_tool_calls_total", "Số lời gọi tool MCP", ["server", "tool", "outcome"])
DENIED = Counter("day28_mcp_tool_denied_total", "Số lời gọi tool MCP bị từ chối", ["server", "tool", "role"])


class Forbidden(Exception):
    pass


def make_server(name: str, instructions: str) -> FastMCP:
    # host 0.0.0.0: tránh FastMCP tự bật chặn Host (chỉ cho localhost) khi gọi qua tên service Docker
    return FastMCP(name, instructions=instructions, host="0.0.0.0", stateless_http=True, json_response=True)


def claims_of(ctx: Context) -> dict:
    req = ctx.request_context.request
    tok = auth.bearer(req.headers.get("authorization") if req is not None else None)
    return auth.verify(tok)


def guard(server: str, ctx: Context, tool: str) -> dict:
    """Verify JWT của CHÍNH request MCP này rồi kiểm ma trận quyền."""
    try:
        c = claims_of(ctx)
    except auth.AuthError as e:
        CALLS.labels(server, tool, "unauthorized").inc()
        raise Forbidden(f"401 KHÔNG XÁC THỰC: {e}") from e
    if not auth.allowed(tool, c["role"]):
        DENIED.labels(server, tool, c["role"]).inc()
        CALLS.labels(server, tool, "denied").inc()
        raise Forbidden(f"403 TỪ CHỐI: vai trò '{c['role']}' không được dùng công cụ {tool}")
    CALLS.labels(server, tool, "ok").inc()
    return c


class JWTMiddleware(BaseHTTPMiddleware):
    """Chặn ở lớp HTTP mọi request /mcp không có JWT hợp lệ (401)."""

    async def dispatch(self, request: Request, call_next):
        if request.url.path.startswith("/mcp"):
            try:
                request.state.claims = auth.verify(auth.bearer(request.headers.get("authorization")))
            except auth.AuthError as e:
                return JSONResponse({"error": str(e)}, status_code=e.status)
        return await call_next(request)


def build_app(mcp: FastMCP):
    app = mcp.streamable_http_app()

    async def health(_):
        return JSONResponse({"status": "ok", "server": mcp.name})

    async def metrics(_):
        return PlainTextResponse(generate_latest().decode(), media_type=CONTENT_TYPE_LATEST)

    app.router.routes.append(Route("/health", health))
    app.router.routes.append(Route("/metrics", metrics))
    app.add_middleware(JWTMiddleware)
    return app


def dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None:
        raise RuntimeError(f"thiếu biến môi trường {name}")
    return v
