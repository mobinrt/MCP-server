import asyncio
import json
import os
import secrets
import sys
import time
from typing import Annotated

import psycopg
import uvicorn
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ResourceError, ToolError
from mcp.server.transport_security import (
    TransportSecurityMiddleware,
    TransportSecuritySettings,
)
from mcp.types import ToolAnnotations
from pydantic import Field
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import ASGIApp, Receive, Scope, Send

from . import store
from .tools import LiveServer, privileged

READ = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, openWorldHint=False, idempotentHint=True
)


def event(action: str, status: str, start: float) -> None:
    print(
        json.dumps(
            dict(
                action=action,
                status=status,
                ms=round(1000 * (time.monotonic() - start), 1),
            )
        ),
        file=sys.stderr,
        flush=True,
    )


def server() -> MCPServer:
    app = LiveServer()

    @app.tool(annotations=READ)
    async def list_datasets() -> list[store.Metadata]:
        """Discover authorized datasets, columns, snapshot generations and encoders."""
        try:
            return await asyncio.to_thread(store.catalog)
        except psycopg.Error:
            raise ToolError("Catalog unavailable") from None

    @app.resource("csv://datasets/{dataset}")
    async def metadata(dataset: str) -> str:
        """Read authorized dataset metadata."""
        try:
            return (await asyncio.to_thread(store.metadata, dataset)).model_dump_json()
        except (LookupError, psycopg.Error):
            raise ResourceError("Dataset unavailable") from None

    @app.tool(annotations=READ)
    async def aggregate_csv(
        dataset: store.Dataset,
        operation: store.Operation = "count",
        column: str | None = None,
        group_by: str | None = None,
        filters: store.Filters | None = None,
    ) -> store.Summary:
        """Count rows or summarize decimal values across all filtered rows. Group by one column, up to 50 groups. Filters use AND. Numeric metrics ignore non-numbers."""
        try:
            return await asyncio.to_thread(
                store.aggregate, dataset, operation, column, group_by, filters
            )
        except (LookupError, ValueError, psycopg.Error):
            raise ToolError("Dataset, column or aggregation unavailable") from None

    @app.tool(annotations=READ)
    async def search_csv(
        dataset: store.Dataset,
        query: Annotated[str, Field(max_length=256)] = "",
        top_k: Annotated[int, Field(ge=1, le=10, strict=True)] = 5,
        method: store.Method = "auto",
        filters: store.Filters | None = None,
    ) -> store.Results:
        """Search authorized records by keyword, semantic similarity, or hybrid RRF. AND filters compare exact text or decimal ranges. Omit query for filter-only search. Cite IDs and revision."""
        started = time.monotonic()
        try:
            result = await asyncio.to_thread(
                store.search, dataset, query, top_k, method, filters
            )
        except LookupError:
            raise ToolError("Dataset unavailable") from None
        except ValueError:
            raise ToolError("Check filters, query and dataset encoder") from None
        except (RuntimeError, psycopg.Error):
            event("search", "unavailable", started)
            raise ToolError("Search temporarily unavailable") from None
        event("search", "ok", started)
        return result

    return app


class Bearer:
    def __init__(self, app: ASGIApp, key: str):
        def valid(key):
            return (
                32 <= len(key) <= 256
                and key.isascii()
                and key.isprintable()
                and " " not in key
            )

        if not valid(key):
            raise ValueError("Set a random 32–256 character bearer key")
        self.app = app
        self.browser_security = TransportSecurityMiddleware(
            TransportSecuritySettings(
                allowed_hosts=[
                    "localhost:*",
                    "127.0.0.1:*",
                    *os.getenv("EVIDENCE_HOSTS", "").split(),
                ],
                allowed_origins=[
                    "http://localhost:*",
                    "http://127.0.0.1:*",
                    *os.getenv("EVIDENCE_ORIGINS", "").split(),
                ],
            )
        )
        self.keys = {b"Bearer " + key.encode(): "reader"}
        for var, role in [
            ("EVIDENCE_ADMIN_KEY", "admin"),
            ("EVIDENCE_PRIVILEGED_KEY", "privileged"),
        ]:
            if token := os.getenv(var):
                header = b"Bearer " + token.encode()
                if not valid(token) or header in self.keys:
                    raise ValueError("Distinct high-entropy keys required")
                self.keys[header] = role

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] == "http" and scope["path"] not in (
            "/live",
            "/ready",
            "/",
            "/console.css",
            "/console.js",
        ):
            headers = [v for k, v in scope["headers"] if k == b"authorization"]
            role = next(
                (
                    v
                    for k, v in self.keys.items()
                    if len(headers) == 1 and secrets.compare_digest(headers[0], k)
                ),
                None,
            )
            if role is None:
                await Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})(
                    scope, receive, send
                )
                return
            if scope["path"].startswith("/api/"):
                failure = await self.browser_security.validate_request(Request(scope))
                if failure is not None:
                    await failure(scope, receive, send)
                    return
            scope["role"] = role
            reset = privileged.set(role in {"admin", "privileged"})
            try:
                await self.app(scope, receive, send)
            finally:
                privileged.reset(reset)
            return
        await self.app(scope, receive, send)


def http_app() -> ASGIApp:
    app = server().streamable_http_app(
        stateless_http=True,
        json_response=True,
        max_request_body_size=16384,
        transport_security=TransportSecuritySettings(
            allowed_hosts=[
                "localhost:*",
                "127.0.0.1:*",
                *os.getenv("EVIDENCE_HOSTS", "").split(),
            ],
            allowed_origins=os.getenv("EVIDENCE_ORIGINS", "").split(),
        ),
    )

    async def probe(request: Request) -> Response:
        if request.url.path == "/ready":
            try:
                await asyncio.to_thread(store.ready)
            except (psycopg.Error, OSError, ValueError, RuntimeError):
                return Response(status_code=503)
        return Response(status_code=204)

    for path in ("/live", "/ready"):
        app.add_route(path, probe, methods=["GET"])
    from .ui import install

    install(app)
    return Bearer(app, os.environ.get("EVIDENCE_KEY", ""))


def serve(http: bool) -> None:

    if http:
        uvicorn.run(
            http_app(),
            host=os.getenv("EVIDENCE_BIND", "127.0.0.1"),
            port=int(os.getenv("EVIDENCE_PORT", "8765")),
            access_log=False,
            proxy_headers=False,
            limit_concurrency=32,
            timeout_keep_alive=5,
            ws="none",
        )
    else:
        server().run()
