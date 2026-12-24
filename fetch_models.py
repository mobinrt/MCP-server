"""Install immutable ONNX weights into a local cache without executing model code."""

import argparse
import hashlib
import os
import subprocess
from pathlib import Path

MODELS = {
    "e5": (
        "Xenova/multilingual-e5-small",
        "761b726dd34fb83930e26aab4e9ac3899aa1fa78",
        "f80102d3f2a1229f387d3c81909990d8945513e347b0eab049f7de3c6f98c193",
        "0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39",
    ),
    "minilm": (
        "Xenova/paraphrase-multilingual-MiniLM-L12-v2",
        "2c4055b12046f11709e9df2c122e59ffbdc2f900",
        "66fc00f5f29afcaff34092e1bdd20008ca3918265a82fb9695a551e510cc4ebc",
        "b60b6b43406a48bf3638526314f3d232d97058bc93472ff2de930d43686fa441",
    ),
}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def fetch(name):
    repo, revision, weights, tokenizer = MODELS[name]
    folder = Path(os.getenv("MODEL_DIR", ".models")) / name
    folder.mkdir(parents=True, exist_ok=True)
    for filename, checksum in [
        ("onnx/model_quantized.onnx", weights),
        ("tokenizer.json", tokenizer),
    ]:
        path = folder / Path(filename).name
        if path.exists() and digest(path) == checksum:
            continue
        tmp = path.with_suffix(".part")
        subprocess.run(
            [
                "curl",
                "--proto",
                "=https",
                "-fsSL",
                "--retry",
                "3",
                "--max-time",
                "600",
                "-o",
                str(tmp),
                f"https://huggingface.co/{repo}/resolve/{revision}/{filename}",
            ],
            check=True,
        )
        if digest(tmp) != checksum:
            raise ValueError(f"Bad digest for {filename}")
        tmp.replace(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("models", nargs="+", choices=MODELS)
    for name in parser.parse_args().models:
        fetch(name)
