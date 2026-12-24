"""One fixed encoder fingerprint per dataset. Never mix vector spaces."""

import json
import math
import os
import ssl
import threading
import time
from functools import lru_cache
from pathlib import Path

import httpx2

from fetch_models import MODELS, digest

_lock = threading.Lock()


def fingerprint() -> str | None:
    name = os.getenv("EMBEDDING_BACKEND", "none")
    if name == "none":
        return None
    if name == "api":
        if not all(
            os.getenv(k)
            for k in ("EMBEDDING_URL", "EMBEDDING_REVISION", "EMBEDDING_MODEL")
        ):
            raise ValueError("Missing API embedding configuration")
        return (
            "api:"
            + os.environ["EMBEDDING_MODEL"]
            + ":"
            + os.environ["EMBEDDING_REVISION"]
        )
    if name not in MODELS:
        raise ValueError("unknown encoder")
    return name + ":" + MODELS[name][1] + ":values-v2"


@lru_cache(maxsize=1)
def _load(name):
    import onnxruntime as ort
    from tokenizers import Tokenizer

    folder = Path(os.getenv("MODEL_DIR", ".models")) / name
    weights, config = folder / "model_quantized.onnx", folder / "tokenizer.json"
    if (digest(weights), digest(config)) != MODELS[name][2:]:
        raise ValueError("invalid encoder assets")
    ort.disable_telemetry_events()
    tokenizer = Tokenizer.from_file(str(config))
    tokenizer.enable_padding(pad_id=1, pad_token="<pad>")
    tokenizer.enable_truncation(max_length=256 if name == "e5" else 128)
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    options.inter_op_num_threads = 1
    return tokenizer, ort.InferenceSession(
        str(weights), options, providers=["CPUExecutionProvider"]
    )


def check_configuration():
    """Warm the verified local session. Readiness never sends records upstream."""
    if not fingerprint():
        return
    if not -1 <= float(os.getenv("MIN_COSINE") or "0") <= 1:
        raise ValueError("Invalid similarity threshold")
    name = os.environ["EMBEDDING_BACKEND"]
    if name == "api":
        from .client import validate_url

        validate_url(os.environ["EMBEDDING_URL"])
    else:
        with _lock:
            _load(name)


def _local(name, texts, query):
    import numpy as np

    prefix = ("query: " if query else "passage: ") if name == "e5" else ""
    with _lock:
        tokenizer, model = _load(name)
        encoded = tokenizer.encode_batch([prefix + t for t in texts])
        mask = np.array([item.attention_mask for item in encoded], dtype=np.int64)
        feed = {
            "input_ids": np.array([item.ids for item in encoded], dtype=np.int64),
            "attention_mask": mask,
            "token_type_ids": np.zeros_like(mask),
        }
        output = model.run(None, {i.name: feed[i.name] for i in model.get_inputs()})[0]
        return ((output * mask[:, :, None]).sum(1) / mask.sum(1)[:, None]).tolist()


def _api(texts):
    from .client import validate_url

    url = os.environ["EMBEDDING_URL"]
    validate_url(url)
    key = os.getenv("EMBEDDING_KEY")
    headers = {"Authorization": "Bearer " + key} if key else {}
    deadline = time.monotonic() + 30
    with (
        httpx2.Client(
            timeout=15,
            trust_env=False,
            verify=ssl.create_default_context(cafile=os.getenv("EMBEDDING_CA_FILE")),
        ) as http,
        http.stream(
            "POST",
            url,
            headers=headers,
            json={"input": texts, "model": os.environ["EMBEDDING_MODEL"]},
        ) as response,
    ):
        response.raise_for_status()
        body = bytearray()
        for data in response.iter_bytes():
            body.extend(data)
            if len(body) > 2_000_000 or time.monotonic() > deadline:
                raise ValueError("oversized vector response")
    items = sorted(json.loads(body)["data"], key=lambda x: x["index"])
    if [x["index"] for x in items] != list(range(len(texts))):
        raise ValueError("invalid vector response")
    return [x["embedding"] for x in items]


def embed(texts: list[str], *, query: bool = False) -> list[str]:
    name = os.environ["EMBEDDING_BACKEND"]
    try:
        vectors = _api(texts) if name == "api" else _local(name, texts, query)
        size = len(vectors[0])
        if not 1 <= size <= 4096 or len(texts) != len(vectors):
            raise ValueError
        output = []
        for vector in vectors:
            norm = math.hypot(*vector)
            if not math.isfinite(norm) or norm == 0 or len(vector) != size:
                raise ValueError
            output.append(json.dumps([round(n / norm, 8) for n in vector]))
        return output
    except Exception as exc:
        raise RuntimeError("Embedding provider unavailable or invalid") from exc
