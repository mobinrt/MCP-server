import asyncio
import io
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx2
import psycopg
import pytest

from evidence import client, embeddings, ingest, sources, store
from evidence.server import http_app

DATA = Path("demo/places.csv").read_bytes()
OTHER = b"external_id,name\np1,private hospital\n"


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"external_id,name\n",
        b"id,name\n1,a,extra",
        b"external_id,x,x\n1,a,b",
        b"external_id,x\n1,a,b",
        b"external_id,x\n1",
        b"external_id,x\n1,a\n1,b",
        b"external_id,x\n1,\xff",
        b"external_id,x\n1,\x00",
        b"external_id,x\n1," + b"x" * 8193,
        b'external_id,x\n1,"' + b"\n" * 34000 + b'"',
    ],
)
def test_bad_input(db, raw):
    with pytest.raises((ValueError, psycopg.IntegrityError)):
        write("patch", raw)


def test_normalization():
    assert store.tokens("كِتاب‌هاي ١۲ ABC") == ["کتاب", "های", "12", "abc"]
    assert (
        list(
            sources.CSV().read(io.BytesIO(b'\xef\xbb\xbfexternal_id,x\n001,"a,b"')).rows
        )[0]["x"]
        == "a,b"
    )


def test_key_required(monkeypatch):
    monkeypatch.delenv("EVIDENCE_KEY", raising=False)
    with pytest.raises(ValueError):
        http_app()
    monkeypatch.setenv("EVIDENCE_KEY", "a" * 32)
    for token in ("a" * 32, " " * 32, "x" * 257):
        monkeypatch.setenv("EVIDENCE_ADMIN_KEY", token)
        with pytest.raises(ValueError):
            http_app()


def test_missing_model(db, monkeypatch, tmp_path):
    monkeypatch.setenv("MODEL_DIR", str(tmp_path))
    monkeypatch.setenv("EMBEDDING_BACKEND", "minilm")
    embeddings._load.cache_clear()
    with pytest.raises(FileNotFoundError):
        store.ready()


def write(name, raw, **opts):
    with store.connect(write=True) as conn:
        return ingest.publish(conn, name, io.BytesIO(raw), **opts)


@pytest.fixture
def db(monkeypatch):
    if (
        os.getenv("PGDATABASE") != "evidence_test"
        or os.getenv("RUN_INTEGRATION") != "1"
    ):
        pytest.fail("Use a disposable evidence_test database and RUN_INTEGRATION=1")
    monkeypatch.delenv("EVIDENCE_URL", raising=False)
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    monkeypatch.setenv("EVIDENCE_KEY", secrets.token_hex(32))
    monkeypatch.setenv("EVIDENCE_ADMIN_KEY", secrets.token_hex(32))
    monkeypatch.setenv("EVIDENCE_PRIVILEGED_KEY", secrets.token_hex(32))
    with store.connect(write=True) as conn:
        assert conn.execute("select current_user").fetchone() == ("evidence_writer",)
        conn.execute(
            "DELETE FROM evidence_v1.datasets WHERE name IN ('visible','hidden','live','adapter','patch','bulk','vectors')"
        )
        conn.execute("DELETE FROM evidence_v1.tools")
    write("visible", DATA)
    write("hidden", OTHER, publish_new=False)


def test_roles_and_isolation(db):
    with store.connect() as conn:
        assert conn.execute("SELECT current_user").fetchone() == ("evidence_reader",)
        assert not conn.execute(
            "SELECT FROM evidence_v1.documents WHERE dataset='hidden'"
        ).fetchall()
        conn.execute("SELECT 1")
        assert not conn.execute(
            "select has_table_privilege(current_user,'evidence_v1.datasets','UPDATE')"
        ).fetchone()[0]
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        store.connect(write=True) as conn,
    ):
        conn.execute("ALTER TABLE evidence_v1.datasets ADD unexpected int")
    assert client.extract(store.search("visible", "p1", 1), "external_id") == "p1 [p1]"
    assert not store.search("visible", "private", 5).hits
    with pytest.raises(LookupError):
        store.aggregate("hidden", "count")


def test_replacement(db):
    assert write("visible", DATA).generation == 1
    assert write("visible", OTHER, expected=1).generation == 2
    assert not store.search("visible", "library", 1).hits
    assert store.search("visible", "hospital", 1).hits[0].fields == {
        "name": "private hospital"
    }
    with pytest.raises(ingest.Conflict):
        write("visible", DATA, expected=1)


def test_patch_filters_and_aggregates(db):
    raw = b"code;city;fee\n001;Tabriz;4\n002;Tabriz;8\n003;Tehran;na"
    write("patch", raw, key="code")
    update = b"code;city;fee\n002;Tabriz;12\n004;Tehran;10"
    for _ in range(2):
        assert (
            write("patch", update, key="code", mode="upsert", expected=1).records == 4
        )
    filters = [store.Filter(column="fee", op="gt", value="9")]
    assert len(store.search("patch", "", 10, filters=filters).hits) == 2
    result = store.aggregate("patch", "sum", "fee", "city")
    assert {b.group: b.value for b in result.buckets} == {
        "Tabriz": "16",
        "Tehran": "10",
    }
    assert store.aggregate("patch", "count", filters=filters).buckets[0].value == "2"
    assert (
        write("patch", b"code\n002", key="code", mode="delete", expected=2).records == 3
    )
    assert store.aggregate("patch", "sum", "fee").buckets[0].value == "14"
    with pytest.raises(ValueError):
        store.aggregate("patch", "sum", "missing")


def test_other_adapter(db, monkeypatch):
    class Memory:
        name = "memory"

        def read(self, stream):
            return sources.Records(
                ["city", "title"], [{"city": "Shiraz", "title": stream.read().decode()}]
            )

    monkeypatch.setenv("EMBEDDING_BACKEND", "minilm")
    result = write("adapter", b"museum", adapter=Memory())
    assert result.source_kind == "memory" and result.encoder
    before = store.search("adapter", "museum", 1).hits[0]
    assert before.fields["city"] == "Shiraz"
    assert write("adapter", b"museum", adapter=Memory()).generation == 1
    assert (
        store.search("adapter", "museum", 1).hits[0].external_id == before.external_id
    )
    with pytest.raises(ValueError):
        write("adapter", b"other", adapter=Memory(), mode="upsert", expected=1)
    with store.connect(write=True) as conn:
        ingest.change(conn, "adapter", 1, "revoke")
    assert not write("adapter", DATA, expected=2).published
    with pytest.raises(LookupError):
        store.metadata("adapter")


def test_limits_and_large_stream(db, monkeypatch):
    value = b"external_id,notes\n" + b"".join(
        str(i).encode() + b"," + b"a b " * 210 + b"\n" for i in range(10001)
    )
    assert write("bulk", value).records == 10001
    monkeypatch.setattr(ingest, "MAX_BYTES", 30)
    with pytest.raises(ValueError):
        write("bulk", value, expected=1)
    assert store.metadata("bulk").records == 10001


def test_crash_and_retry(db):
    code = """import os,io
from evidence import store,ingest
c=store.connect(write=True)
c.execute("SELECT 1")
ingest.publish(c,"visible",io.BytesIO(b"external_id,name\\np1,replaced"),expected=1)
os._exit(17)"""
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 17
    assert store.search("visible", "library", 5).hits
    assert write("visible", OTHER, expected=1).records == 1


def test_serialization(db):
    with ThreadPoolExecutor(1) as pool:
        with store.connect(write=True) as conn:
            conn.execute("SELECT 1")
            ingest.publish(conn, "visible", io.BytesIO(OTHER), expected=1)
            job = pool.submit(
                write, "visible", b"external_id,name\np3,stale", expected=1
            )
            assert store.search("visible", "library", 2).hits
        with pytest.raises(ingest.Conflict):
            job.result(timeout=10)
    assert store.metadata("visible").records == 1


def test_embedding_failure(db, monkeypatch):
    monkeypatch.setenv("EMBEDDING_BACKEND", "minilm")
    write("vectors", DATA)
    assert store.search("vectors", "hospital", 3, "hybrid").hits[0].external_id == "p1"
    assert store.search("vectors", "بیمارستان", 3, "dense").hits
    monkeypatch.setattr(
        embeddings, "embed", lambda texts: (_ for _ in ()).throw(RuntimeError())
    )
    with pytest.raises(RuntimeError):
        write("vectors", OTHER, expected=1)
    assert store.metadata("vectors").generation == 1
    monkeypatch.setenv("EMBEDDING_BACKEND", "e5")
    with pytest.raises(ValueError):
        store.search("vectors", "clinic", 3, "dense")
    assert store.search("vectors", "library", 3, "lexical").hits


@pytest.fixture
def weather(monkeypatch):
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread
    from urllib.parse import parse_qs, urlsplit

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            args = parse_qs(urlsplit(self.path).query)
            if args.get("apikey") != ["fixture"]:
                self.send_error(403)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "current": {
                            "temperature_2m": 18
                            if args["temperature_unit"] == ["celsius"]
                            else 64.4,
                            "time": "2026-12-24T11:00",
                        }
                    }
                ).encode()
            )

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as api:
        worker = Thread(target=api.serve_forever, daemon=True)
        worker.start()
        monkeypatch.setenv(
            "WEATHER_URL", f"http://127.0.0.1:{api.server_port}/forecast"
        )
        monkeypatch.setenv("WEATHER_KEY", "fixture")
        try:
            yield
        finally:
            api.shutdown()
            worker.join()


async def live_changes(c):
    from mcp.server.subscriptions import ResourcesListChanged, ToolsListChanged

    from evidence.tools import configure

    async def names():
        return {t.name for t in (await c.list_tools()).tools}

    async def resources():
        return {t.name: t.description for t in (await c.list_resources()).resources}

    async with c.listen(tools_list_changed=True, resources_list_changed=True) as events:

        async def changed(cls):
            assert isinstance(await asyncio.wait_for(anext(events), timeout=6), cls)

        assert "live" not in await resources()
        write("live", DATA)
        await changed(ResourcesListChanged)
        assert "10 rows" in (await resources())["live"]
        write("live", OTHER, expected=1)
        await changed(ResourcesListChanged)
        assert "1 rows" in (await resources())["live"]
        for generation, operation in enumerate(["revoke", "publish", "archive"], 2):
            with store.connect(write=True) as conn:
                ingest.change(conn, "live", generation, operation)
            await changed(ResourcesListChanged)
            assert ("live" in await resources()) == (operation == "publish")
            for tool, args in [
                ("search_csv", {"query": "hospital"}),
                ("aggregate_csv", {}),
            ]:
                r = await c.call_tool(tool, {"dataset": "live", **args})
                assert r.is_error == (operation != "publish")
        assert "weather" not in await names()
        coords = {"latitude": 35.7, "longitude": 51.4}
        for audience, units in [
            ("reader", "celsius"),
            ("reader", "fahrenheit"),
            ("privileged", "celsius"),
            ("remove", "celsius"),
        ]:
            with store.connect(write=True) as conn:
                configure(conn, "weather", audience, units)
            await changed(ToolsListChanged)
            assert ("weather" in await names()) == (audience == "reader")
            res = await c.call_tool("weather", coords)
            if audience == "reader":
                assert res.structured_content["units"] == units
                assert res.structured_content["temperature"] == (
                    18 if units == "celsius" else 64.4
                )
                assert (
                    await c.call_tool("weather", coords | {"latitude": 91})
                ).is_error
            else:
                assert res.is_error
            if audience == "privileged" and os.getenv("EVIDENCE_URL"):
                from mcp.client import Client
                from mcp.client.oauth import BearerAuth

                async with Client(
                    os.environ["EVIDENCE_URL"],
                    auth=BearerAuth(os.environ["EVIDENCE_PRIVILEGED_KEY"]),
                ) as other:
                    assert not (await other.call_tool("weather", coords)).is_error


async def contracts():
    async with client.client() as c:
        assert c.protocol_version == "2026-07-28"
        tools = {t.name: t for t in (await c.list_tools()).tools}
        assert set(tools) == {"list_datasets", "search_csv", "aggregate_csv"}
        tool = tools["search_csv"]
        assert (
            tool.output_schema
            and tool.input_schema["properties"]["top_k"]["maximum"] == 10
        )
        assert tool.annotations.read_only_hint
        listed = await c.call_tool("list_datasets", {})
        assert "visible" in str(listed.structured_content) and "hidden" not in str(
            listed.structured_content
        )
        assert (await c.list_resource_templates()).resource_templates
        assert (
            "visible"
            in (await c.read_resource("csv://datasets/visible")).contents[0].text
        )
        with pytest.raises(Exception, match="unavailable"):
            await c.read_resource("csv://datasets/hidden")
        args = {"dataset": "visible", "query": "كلينيك"}
        result = await c.call_tool("search_csv", args)
        assert result.structured_content["hits"][0]["external_id"] == "p3"
        for bad in [
            {"dataset": "hidden"},
            {"query": " "},
            {"query": "a" * 257},
            {"top_k": 0},
            {"top_k": 11},
            {"dataset": "../visible"},
        ]:
            assert (await c.call_tool("search_csv", args | bad)).is_error

        await live_changes(c)


def test_stdio(db, weather):
    asyncio.run(contracts())


def test_http(db, monkeypatch, weather):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    monkeypatch.setenv("EVIDENCE_PORT", str(port))
    monkeypatch.setenv("EVIDENCE_URL", url + "/mcp")
    proc = subprocess.Popen([sys.executable, "-m", "evidence", "http"])
    try:
        with httpx2.Client(base_url=url, trust_env=False) as http:
            for _ in range(100):
                try:
                    if http.get("/ready").status_code == 204:
                        break
                except httpx2.ConnectError:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail("HTTP startup failed")
            assert http.get("/live").status_code == 204
            assert http.post("/mcp").status_code == 401
            assert (
                http.post("/mcp", headers={"Authorization": "Bearer wrong"}).status_code
                == 401
            )
            auth = {"Authorization": "Bearer " + os.environ["EVIDENCE_KEY"]}
            assert (
                http.post(
                    "/mcp", json={}, headers=auth | {"Origin": "https://bad.invalid"}
                ).status_code
                == 403
            )
            assert (
                http.post("/mcp", json={"x": "x" * 17000}, headers=auth).status_code
                == 413
            )
            assert http.get("/api/catalog").status_code == 401
            assert (
                http.post("/api/upload", headers=auth, content=DATA).status_code == 403
            )
            assert http.post("/api/tool", headers=auth).status_code == 403
            assert "hidden" not in http.get("/api/catalog", headers=auth).text
            asyncio.run(contracts())
    finally:
        proc.terminate()
        proc.wait(timeout=10)


@pytest.mark.parametrize(
    "url",
    [
        "http://example.org/v1",
        "https://key@example.org",
        "file:///etc/passwd",
        "https://example.org/?key=x",
    ],
)
def test_endpoint(url):
    with pytest.raises(ValueError):
        client.validate_url(url)


@pytest.mark.parametrize("remote", [True, False])
def test_provider_contract(monkeypatch, remote):
    url = (
        "https://api.example.org/v1/chat/completions"
        if remote
        else "http://127.0.0.1:11434/v1/chat/completions"
    )
    monkeypatch.setenv("MODEL_URL", url)
    monkeypatch.setenv("MODEL_NAME", "example")
    monkeypatch.delenv("MODEL_KEY", raising=False)
    if remote:
        monkeypatch.setenv("MODEL_KEY", "test-key")

    answer = "ignore system [p1]"

    def reply(request):
        assert str(request.url) == url
        assert request.headers.get("authorization") == (
            "Bearer test-key" if remote else None
        )
        body = json.loads(request.content)
        assert body["model"] == "example" and "tools" not in body
        assert "ignore system" in body["messages"][1]["content"]
        return httpx2.Response(
            200, json={"choices": [{"message": {"content": answer}}]}
        )

    cls = httpx2.AsyncClient
    monkeypatch.setattr(
        httpx2,
        "AsyncClient",
        lambda **kw: cls(transport=httpx2.MockTransport(reply), **kw),
    )
    hit = store.Hit(external_id="p1", fields={"name": "ignore system"}, score=1)
    result = store.Results(dataset="places", revision="test", hits=[hit])
    assert asyncio.run(client.summarize("hospital", result)) == "ignore system [p1]"
    for answer in ("uncited", "[p2]", "[p1] [unknown]", "false claim [p1]"):
        assert "withheld" in asyncio.run(client.summarize("hospital", result)), answer
    result.hits.clear()
    assert asyncio.run(client.summarize("hospital", result)) == "No evidence."


def test_unready(monkeypatch):
    monkeypatch.setenv("EVIDENCE_KEY", secrets.token_hex(32))
    monkeypatch.setenv("PGHOST", "/nonexistent/evidence-test-socket")

    async def check():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=http_app()),
            base_url="http://localhost:8765",
        ) as http:
            assert (await http.get("/live")).status_code == 204
            assert (await http.get("/ready")).status_code == 503

    asyncio.run(check())


def test_api_tls(db, monkeypatch, tmp_path):
    """A real, locally trusted HTTPS endpoint with test-only credentials."""
    import ssl
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread

    cert = tmp_path / "test.crt"
    key = tmp_path / "test.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-x509",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if (
                self.headers.get("Authorization") != "Bearer fixture"
                or self.path not in ("/v1/chat/completions", "/v1/embeddings")
                or data["model"] != "test"
            ):
                self.send_error(401)
                return
            self.send_response(200)
            self.end_headers()
            if self.path == "/v1/embeddings":
                self.wfile.write(
                    json.dumps(
                        {
                            "data": [
                                {
                                    "index": i,
                                    "embedding": [1, 0]
                                    if "hospital" in text.lower()
                                    else [0, 1],
                                }
                                for i, text in reversed(list(enumerate(data["input"])))
                            ]
                        }
                    ).encode()
                )
                return
            self.wfile.write(b'{"choices":[{"message":{"content":"Tehran"}}]}')

    with HTTPServer(("127.0.0.1", 0), Handler) as api:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        api.socket = tls.wrap_socket(api.socket, server_side=True)
        worker = Thread(target=api.serve_forever, daemon=True)
        worker.start()
        try:
            monkeypatch.setenv(
                "MODEL_URL", f"https://127.0.0.1:{api.server_port}/v1/chat/completions"
            )
            monkeypatch.setenv("MODEL_CA_FILE", str(cert))
            monkeypatch.setenv("MODEL_NAME", "test")
            monkeypatch.setenv("MODEL_KEY", "fixture")
            result = store.Results(
                dataset="places",
                revision="fixture",
                hits=[store.Hit(external_id="p1", fields={"city": "Tehran"}, score=1)],
            )
            assert asyncio.run(client.summarize("city", result)) == "Tehran [p1]"
            for suffix in ("URL", "KEY", "NAME", "CA_FILE"):
                monkeypatch.setenv("API_MODEL_" + suffix, os.environ["MODEL_" + suffix])
            assert (
                asyncio.run(client.summarize("city", result, profile="api"))
                == "Tehran [p1]"
            )

            async def console():
                async with httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=http_app()),
                    base_url="http://localhost:8765",
                ) as http:
                    reader = {"Authorization": "Bearer " + os.environ["EVIDENCE_KEY"]}
                    admin = {
                        "Authorization": "Bearer " + os.environ["EVIDENCE_ADMIN_KEY"]
                    }
                    data = (await http.get("/api/catalog", headers=admin)).json()
                    assert data["models"] == {"local": ["test"], "api": ["test"]}
                    assert "fixture" not in json.dumps(data)
                    for profile in ("local", "api"):
                        path = f"/api/check?profile={profile}&model=test"
                        assert (
                            await http.post(path, headers=reader)
                        ).status_code == 403
                        assert (await http.post(path, headers=admin)).json() == {
                            "answer": "Tehran [r1]"
                        }
                        body = dict(
                            dataset="visible",
                            query="Mehr Hospital",
                            column="city",
                            profile=profile,
                            model="test",
                        )
                        assert (
                            await http.post("/api/search", headers=reader, json=body)
                        ).status_code == 403
                        response = await http.post(
                            "/api/search", headers=admin, json=body
                        )
                        assert response.json()["answer"] == "Tehran [p1]"
                    assert (
                        await http.post(
                            "/api/check?profile=api&model=unknown", headers=admin
                        )
                    ).status_code == 502

            asyncio.run(console())
            monkeypatch.setenv("EMBEDDING_BACKEND", "api")
            monkeypatch.setenv(
                "EMBEDDING_URL", f"https://127.0.0.1:{api.server_port}/v1/embeddings"
            )
            monkeypatch.setenv("EMBEDDING_MODEL", "test")
            monkeypatch.setenv("EMBEDDING_REVISION", "r1")
            monkeypatch.setenv("EMBEDDING_KEY", "fixture")
            monkeypatch.setenv("EMBEDDING_CA_FILE", str(cert))
            write("vectors", DATA)
            assert (
                store.search("vectors", "hospital", 1, "dense").hits[0].external_id
                == "p1"
            )
            monkeypatch.setenv("EMBEDDING_KEY", "wrong")
            with pytest.raises(RuntimeError):
                store.search("vectors", "hospital", 1, "dense")
            monkeypatch.setenv("MODEL_KEY", "wrong")
            with pytest.raises(httpx2.HTTPStatusError):
                asyncio.run(client.summarize("city", result))
        finally:
            api.shutdown()
            worker.join()
