"""Measure sequential SDK calls against demo/places.csv, excluding discovery."""

import asyncio
import hashlib
import json
import statistics
import time
from pathlib import Path

from evidence.client import client


async def benchmark():
    cases = json.loads(Path("demo/queries.json").read_text())
    expected = hashlib.sha256(Path("demo/places.csv").read_bytes()).hexdigest()
    timings = []
    ranks = []
    async with client() as c:
        await c.list_tools()
        for iteration in range(10):
            for query, key in cases:
                start = time.perf_counter()
                result = await c.call_tool(
                    "search_csv", {"query": query, "dataset": "places", "top_k": 3}
                )
                timings.append(1000 * (time.perf_counter() - start))
                data = result.structured_content
                if result.is_error or data["revision"] != expected:
                    raise RuntimeError("load the demo snapshot first")
                ids = [hit["external_id"] for hit in data["hits"]]
                if iteration == 0:
                    ranks.append(ids.index(key) + 1 if key in ids else 0)
                    if ranks[-1] != 1:
                        print("miss", query, ids)
    print(
        json.dumps(
            {
                "cases": len(cases),
                "hit@1": ranks.count(1) / len(cases),
                "hit@3": sum(bool(r) for r in ranks) / len(cases),
                "requests": len(timings),
                "p50_ms": statistics.median(timings),
                "p95_ms": statistics.quantiles(timings, n=20)[18],
            }
        )
    )
    if ranks.count(1) / len(cases) < 0.8:
        raise SystemExit("retrieval quality below demo target")


if __name__ == "__main__":
    asyncio.run(benchmark())
