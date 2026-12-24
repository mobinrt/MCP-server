"""Small same-origin console. Provider secrets never enter browser responses."""

import asyncio
import csv
import tempfile
from pathlib import Path
from typing import Literal

import psycopg
from pydantic import BaseModel, Field
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse

from . import client, ingest, store
from .tools import configure, registry

WEB = Path(__file__).with_name("web")
SECURITY = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    "Referrer-Policy": "no-referrer",
}


class Query(BaseModel, extra="forbid"):
    dataset: store.Dataset
    query: str = Field(max_length=256)
    method: store.Method = "auto"
    filters: store.Filters | None = None
    operation: store.Operation | None = None
    group_by: str | None = None
    column: str | None = None
    model: str | None = None
    profile: Literal["extract", "local", "api"] = "extract"


def reply(data, status=200):
    return JSONResponse(data, status_code=status, headers=SECURITY)


def install(app):
    uploads = asyncio.Semaphore(2)

    async def static(request):
        return FileResponse(
            WEB
            / {
                "/": "index.html",
                "/console.css": "console.css",
                "/console.js": "console.js",
            }[request.url.path],
            headers=SECURITY,
        )

    for path in ("/", "/console.css", "/console.js"):
        app.add_route(path, static, methods=["GET"])

    async def api(request: Request):
        action = request.path_params["action"]
        admin = request.scope["role"] == "admin"
        params = request.query_params
        try:
            if action == "catalog":
                datasets = await asyncio.to_thread(store.catalog, manage=admin)
                models = client.profiles() if admin else {}
                return reply(
                    dict(
                        admin=admin,
                        datasets=[d.model_dump() for d in datasets],
                        models=models,
                        tools=await asyncio.to_thread(registry) if admin else {},
                    )
                )
            if request.method != "POST":
                return reply({"error": "POST required"}, 405)
            if action == "search":
                body = bytearray()
                async for part in request.stream():
                    body.extend(part)
                    if len(body) > 16384:
                        return reply({"error": "Request too large"}, 413)
                q = Query.model_validate_json(body)
                if q.operation:
                    summary = await asyncio.to_thread(
                        store.aggregate,
                        q.dataset,
                        q.operation,
                        q.column,
                        q.group_by,
                        q.filters,
                    )
                    return reply(summary.model_dump())
                result = await asyncio.to_thread(
                    store.search, q.dataset, q.query, 5, q.method, q.filters
                )
                answer = None
                if q.profile != "extract":
                    if not admin:
                        return reply({"error": "Operator required"}, 403)
                    try:
                        async with asyncio.timeout(45):
                            answer = await client.summarize(
                                q.query,
                                result,
                                column=q.column,
                                profile=q.profile,
                                model=q.model,
                            )
                    except Exception:
                        answer = "Provider unavailable. Review the source records."
                elif q.column:
                    answer = client.extract(result, q.column)
                if (
                    await asyncio.to_thread(store.metadata, q.dataset)
                ).revision != result.revision:
                    raise ingest.Conflict
                return reply(dict(**result.model_dump(), answer=answer))
            if not admin:
                return reply({"error": "Operator required"}, 403)
            if action == "check":
                example = store.Results(
                    dataset="check",
                    revision="test",
                    hits=[
                        store.Hit(external_id="r1", score=1, fields={"city": "Tehran"})
                    ],
                )
                try:
                    answer = await client.summarize(
                        "city",
                        example,
                        profile=params["profile"],
                        model=params["model"],
                        column="city",
                    )
                except Exception:
                    return reply(
                        {"error": "Check provider URL, credentials and model."}, 502
                    )
                return reply({"answer": answer})
            if action == "upload":
                if uploads.locked():
                    return reply({"error": "Upload capacity reached"}, 429)
                async with uploads, asyncio.timeout(900):
                    with tempfile.TemporaryFile() as spool:
                        async for part in request.stream():
                            if spool.tell() + len(part) > ingest.MAX_BYTES:
                                return reply({"error": "CSV byte limit exceeded"}, 413)
                            await asyncio.to_thread(spool.write, part)
                        spool.seek(0)

                        def load():
                            with store.connect(write=True) as db:
                                return ingest.publish(
                                    db,
                                    params["name"],
                                    spool,
                                    expected=int(params["expected"]),
                                    mode=params.get("mode", "replace"),
                                    key=params.get("key") or None,
                                    publish_new=params.get("private") != "true",
                                )

                        return reply((await asyncio.to_thread(load)).model_dump())

            def change():
                with store.connect(write=True) as db:
                    if action == "tool":
                        configure(
                            db,
                            params["name"],
                            params["audience"],
                            params.get("units", "celsius"),
                        )
                    else:
                        ingest.change(
                            db, params["name"], int(params["expected"]), action
                        )

            await asyncio.to_thread(change)
            return reply({"ok": True})
        except ingest.Conflict:
            return reply({"error": "Dataset changed. Refresh and retry."}, 409)
        except (ValueError, KeyError, csv.Error, psycopg.IntegrityError):
            return reply(
                {"error": "Check columns, IDs, CSV shape, query or encoder."}, 400
            )
        except LookupError:
            return reply({"error": "Dataset unavailable"}, 404)
        except (RuntimeError, psycopg.Error, TimeoutError):
            return reply(
                {"error": "Service unavailable. Refresh before retrying."}, 503
            )

    app.add_route("/api/{action}", api, methods=["GET", "POST"])
