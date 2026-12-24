import asyncio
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
import pytest

from evidence import client, store
from evidence.server import http_app

DATA = Path("demo/places.csv").read_bytes()
OTHER = b"external_id,name\np1,private hospital\n"


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"external_id,name\n",
        b"id,name\n1,a",
        b"external_id,x,x\n1,a,b",
        b"external_id,x\n1,a,b",
        b"external_id,x\n1",
        b"external_id,x\n1,a\n1,b",
        b"external_id,x\n1,\xff",
        b"external_id,x\n1,\x00",
        b"external_id,x\n1," + b"x" * 4097,
        b"x" * (store.MAX_BYTES + 1),
    ],
)
def test_bad_input(raw):
    with pytest.raises(ValueError):
        store.parse(raw)


def test_normalization():
    assert store.tokens("كِتاب‌هاي ١۲ ABC") == ["کتاب", "های", "12", "abc"]
    assert store.parse(b'\xef\xbb\xbfexternal_id,x\n001,"a,b"')[1]["001"][0] == {
        "x": "a,b"
    }


def test_key_required(monkeypatch):
    monkeypatch.delenv("EVIDENCE_KEY", raising=False)
    with pytest.raises(ValueError):
        http_app(("visible",))


@pytest.fixture
def db(monkeypatch):
    if os.getenv("PGDATABASE") != "evidence_test":
        pytest.skip("integration requires disposable PGDATABASE=evidence_test")
    monkeypatch.delenv("EVIDENCE_URL", raising=False)
    monkeypatch.setenv("EVIDENCE_DATASETS", "visible")
    monkeypatch.setenv("EVIDENCE_KEY", secrets.token_hex(32))
    subprocess.run([sys.executable, "-m", "evidence", "migrate"], check=True)
    with store.connect(write=True) as conn:
        store.replace(conn, "visible", DATA)
        store.replace(conn, "hidden", OTHER)


def test_replacement(db):
    with store.connect(write=True) as conn:
        before = conn.execute(
            "SELECT xmin FROM evidence_v1.datasets WHERE name='visible'"
        ).fetchone()
        store.replace(conn, "visible", DATA)
        assert (
            before
            == conn.execute(
                "SELECT xmin FROM evidence_v1.datasets WHERE name='visible'"
            ).fetchone()
        )
    assert store.search(("visible", "hidden"), "visible", "private", 1).hits == []
    with store.connect(write=True) as conn:
        store.replace(conn, "visible", OTHER)
    assert not store.search(("visible",), "visible", "library", 1).hits
    assert store.search(("visible",), "visible", "hospital", 1).hits[0].fields == {
        "name": "private hospital"
    }


def test_crash_and_retry(db):
    # Simulate process death after COPY, before commit. No Python rollback handler.
    code = """import os
from evidence.store import connect,replace
c=connect(write=True)
c.execute("SELECT 1")
replace(c,"visible",b"external_id,name\\np1,replaced")
os._exit(17)"""
    assert subprocess.run([sys.executable, "-c", code]).returncode == 17
    assert store.search(("visible",), "visible", "library", 5).hits
    with store.connect(write=True) as conn:
        assert store.replace(conn, "visible", OTHER).records == 1


def test_serialization(db):
    def write():
        with store.connect(write=True) as conn:
            return store.replace(conn, "visible", DATA)

    with ThreadPoolExecutor(1) as pool:
        with store.connect(write=True) as conn:
            conn.execute("SELECT 1")
            store.replace(conn, "visible", OTHER)
            job = pool.submit(write)
            assert store.search(("visible",), "visible", "library", 2).hits
            assert not job.done()
        assert job.result(timeout=10).records == 10
    assert len(store.search(("visible",), "visible", "library", 2).hits) == 2


async def contracts():
    async with client.client() as c:
        assert c.protocol_version == "2026-07-28"
        tools = {t.name: t for t in (await c.list_tools()).tools}
        assert set(tools) == {"list_datasets", "search_csv"}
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


def test_stdio(db):
    asyncio.run(contracts())


def test_http(db, monkeypatch):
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

    answer = "[p1]"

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
    assert asyncio.run(client.summarize("hospital", result)) == "[p1]"
    for answer in ("uncited", "[p2]", "[p1] [unknown]"):
        assert "withheld" in asyncio.run(client.summarize("hospital", result)), answer
    result.hits.clear()
    assert asyncio.run(client.summarize("hospital", result)) == "No evidence."


def test_unready(monkeypatch):
    monkeypatch.setenv("EVIDENCE_KEY", secrets.token_hex(32))
    monkeypatch.setenv("PGHOST", "/nonexistent/evidence-test-socket")

    async def check():
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=http_app(("visible",))),
            base_url="http://localhost",
        ) as http:
            assert (await http.get("/live")).status_code == 204
            assert (await http.get("/ready")).status_code == 503

    asyncio.run(check())


def test_api_tls(monkeypatch, tmp_path):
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
                or self.path != "/v1/chat/completions"
                or data["model"] != "test"
            ):
                self.send_error(401)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"choices":[{"message":{"content":"Tehran [p1]"}}]}')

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
            monkeypatch.setenv("MODEL_KEY", "wrong")
            with pytest.raises(httpx2.HTTPStatusError):
                asyncio.run(client.summarize("city", result))
        finally:
            api.shutdown()
            worker.join()
