"""Reproducible benchmark in a disposable database with pre-provisioned roles."""

import csv
import io
import json
import os
import resource
import statistics
import sys
import time
from pathlib import Path

from evidence import client, ingest, store

negative = [
    "volcanic lava",
    "cosmic radiation",
    "medieval philosophy",
    "recipe for sushi",
    "ocean salinity",
    "quantum computing",
    "penguin habitat",
    "dinosaurs",
    "مرجان دریایی",
    "مهاجرت پرندگان",
    "تاریخ روم باستان",
    "طرز تهیه پیتزا",
    "حلقه های زحل",
    "ساختار اتم",
    "هوش مصنوعی",
    "قله اورست",
]


def fixture():
    f = io.StringIO()
    w = csv.writer(f)
    w.writerow(["external_id", "service", "city", "fee"])
    cases = []
    cities = ["Tabriz", "تهران", "Shiraz", "کرمان", "Rasht", "مشهد"]
    for i, (en, fa, q, p) in enumerate(
        csv.reader(Path("demo/topics.tsv").read_text().splitlines(), delimiter="\t")
    ):
        rid = f"svc-{i + 101}"
        w.writerow([rid, en if i % 2 else fa, cities[i % 6], i * 5])
        cases.extend([("en", q, rid), ("fa", p, rid)])
        if i % 2 == 0:
            cases.append(("id", rid, rid))
        else:
            cases.append(("exact", en, rid))
    for j in range(160):
        w.writerow(
            [
                f"extra-{j}",
                [
                    "Community hall",
                    "مرکز فرهنگی",
                    "City council",
                    "فروشگاه محلی",
                    "Student center",
                ][j % 5],
                cities[j % 6],
                j,
            ]
        )
    return f.getvalue().encode(), cases + [("none", q, None) for q in negative]


def evaluate(model):
    os.environ["EMBEDDING_BACKEND"] = model
    raw, cases = fixture()
    name = "bench_" + model
    start = time.perf_counter()
    with store.connect(write=True) as db:
        ingest.publish(
            db,
            name,
            io.BytesIO(raw),
            expected=next(
                (x.generation for x in store.catalog(manage=True, name=name)), 0
            ),
        )
    print("index_s", round(time.perf_counter() - start, 2), flush=True)
    baseline = 0
    for method in ["lexical", "dense", "hybrid"]:
        times = []
        ranks = []
        scores = {}
        abstain = []
        answers = []
        for kind, query, expected in cases:
            start = time.perf_counter()
            result = store.search(name, query, 5, method)
            times.append(1000 * (time.perf_counter() - start))
            ids = [h.external_id for h in result.hits]
            if expected is None:
                abstain.append(not ids)
                continue
            rank = ids.index(expected) + 1 if expected in ids else 0
            ranks.append(rank)
            scores.setdefault(kind, []).append(rank == 1)
            answers.append(
                client.extract(result, "fee")
                == f"{(int(expected[4:]) - 101) * 5} [{expected}]"
            )
        metrics = dict(
            model=model,
            method=method,
            queries=len(times),
            hit1=statistics.mean(r == 1 for r in ranks),
            answer_accuracy=statistics.mean(answers),
            recall5=statistics.mean(bool(x) for x in ranks),
            mrr5=statistics.mean(1 / r if r else 0 for r in ranks),
            abstention=statistics.mean(abstain),
            p50=statistics.median(times),
            p95=statistics.quantiles(times, n=20)[18],
            rss_mib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
            **{k: statistics.mean(v) for k, v in scores.items()},
        )
        print(json.dumps(metrics), flush=True)
        if method == "lexical":
            baseline = metrics["hit1"]
        if method == "hybrid" and model == "minilm":
            floors = {
                "hit1": max(0.75, baseline + 0.25),
                "answer_accuracy": 0.75,
                "recall5": 0.78,
                "abstention": 0.75,
                "id": 1,
                "en": 0.60,
                "fa": 0.60,
            }
            if (
                len(times) != 112
                or any(metrics[k] < v for k, v in floors.items())
                or metrics["p95"] > 500
                or metrics["rss_mib"] > 1536
            ):
                sys.exit("Hybrid benchmark outside acceptance bounds")


if __name__ == "__main__":
    if (
        os.environ.get("PGDATABASE") != "evidence_test"
        or os.getenv("RUN_INTEGRATION") != "1"
        or sys.argv[1:] not in (["e5"], ["minilm"])
    ):
        sys.exit("Requires disposable evidence_test")
    evaluate(sys.argv[1])
