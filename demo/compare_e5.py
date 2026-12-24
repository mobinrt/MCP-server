"""Optional offline experiment only. Use a separate sentence-transformers environment."""

import csv
import json
import time
from pathlib import Path

from sentence_transformers import SentenceTransformer

model = SentenceTransformer(
    "intfloat/multilingual-e5-base",
    revision="835193815a3936a24a0ee7dc9e3d48c1fbb19c55",
    device="cpu",
    local_files_only=True,
)
cases = json.loads(Path("demo/queries.json").read_text())
rows = list(csv.DictReader(Path("demo/places.csv").open()))
texts = [
    "passage: " + " | ".join(f"{k}: {v}" for k, v in row.items() if k != "external_id")
    for row in rows
]
vectors = model.encode(texts, normalize_embeddings=True)
start = time.monotonic()
hits = 0
for query, key in cases:
    scores = vectors @ model.encode("query: " + query, normalize_embeddings=True)
    predicted = rows[scores.argmax()]["external_id"]
    hits += predicted == key
    if predicted != key:
        print("miss", query, predicted)
print(
    "hit@1", hits, len(cases), "mean ms", 1000 * (time.monotonic() - start) / len(cases)
)
