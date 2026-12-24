"""An adapter reads a seekable binary stream and exposes one ordered schema plus records."""

import csv
import io
from collections.abc import Iterable
from dataclasses import dataclass
from typing import BinaryIO, Protocol


@dataclass(frozen=True)
class Records:
    columns: list[str]
    rows: Iterable[dict[str, str]]


class Source(Protocol):
    name: str

    def read(self, stream: BinaryIO) -> Records: ...


class CSV:
    name = "csv"

    def read(self, stream: BinaryIO) -> Records:
        text = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
        sample = text.read(8192)
        text.seek(0)
        try:
            delimiter = csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
        except csv.Error:
            delimiter = ","
        # Bound CSV parser allocation even for millions of empty cells or
        # unterminated quoted records. A legal row fits after quote escaping.
        remaining = 33792

        def lines():
            nonlocal remaining
            while line := text.readline(remaining + 1):
                remaining -= len(line)
                if remaining < 0:
                    raise ValueError("CSV record too long")
                yield line

        reader = csv.reader(lines(), delimiter=delimiter, strict=True)
        headers = [x.strip() for x in next(reader, [])]
        if len(set(headers)) != len(headers):
            raise ValueError("Duplicate headers")

        def rows():
            nonlocal remaining
            remaining = 33792
            for row in reader:
                remaining = 33792
                if not row:
                    continue
                if len(row) != len(headers):
                    raise ValueError(f"CSV shape mismatch at line {reader.line_num}")
                yield dict(zip(headers, row, strict=True))

        return Records(headers, rows())
