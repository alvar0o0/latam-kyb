"""Schema-drift detector — validates real incoming columns/values against `schemas/source_contracts.json`.

Inspired by the llm-mapper pattern, but 100% deterministic: no model maps columns at runtime. If a
government renames, drops, reorders or retypes a column, ingestion fails fast with a structured diff.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

CONTRACTS_PATH = Path(__file__).resolve().parents[2] / "schemas" / "source_contracts.json"


class SchemaDriftError(RuntimeError):
    def __init__(self, diff: "DriftDiff"):
        self.diff = diff
        super().__init__(f"Schema drift in `{diff.source}`: {json.dumps(diff.as_dict(), ensure_ascii=False)}")


@dataclass
class DriftDiff:
    source: str
    missing: list[str] = field(default_factory=list)
    unexpected: list[str] = field(default_factory=list)
    reordered: bool = False
    column_count: tuple[int, int] | None = None  # (expected, observed)
    failed_probes: dict[str, float] = field(default_factory=dict)  # column -> observed match ratio

    @property
    def ok(self) -> bool:
        return not (self.missing or self.unexpected or self.reordered or self.column_count or self.failed_probes)

    def as_dict(self) -> dict[str, Any]:
        return {k: v for k, v in asdict(self).items() if v not in (None, [], {}, False)}


@lru_cache(maxsize=1)
def load_contracts(path: str | None = None) -> dict[str, Any]:
    return json.loads(Path(path or CONTRACTS_PATH).read_text(encoding="utf-8"))


def get_contract(source: str) -> dict[str, Any]:
    try:
        return load_contracts()["sources"][source]
    except KeyError as exc:
        raise KeyError(f"No contract for source `{source}`") from exc


def contract_hash(source: str) -> str:
    blob = json.dumps(get_contract(source), sort_keys=True, ensure_ascii=False).encode()
    return hashlib.sha256(blob).hexdigest()[:16]


def _norm(name: str) -> str:
    return re.sub(r"\s+", " ", name.replace("﻿", "")).strip()


def diff_columns(source: str, observed: Sequence[str], contract: dict[str, Any] | None = None) -> DriftDiff:
    contract = contract or get_contract(source)
    expected = [_norm(c) for c in contract["columns"]]
    seen = [_norm(c) for c in observed]
    diff = DriftDiff(source=source)
    mode = contract["mode"]
    if mode == "positional":
        if len(seen) != len(expected):
            diff.column_count = (len(expected), len(seen))
        return diff
    diff.missing = [c for c in expected if c not in seen]
    if mode == "exact":
        diff.unexpected = [c for c in seen if c not in expected]
        diff.reordered = not diff.missing and not diff.unexpected and seen != expected
    return diff


def probe_rows(source: str, rows: Iterable[dict[str, Any]], contract: dict[str, Any] | None = None, limit: int = 2000) -> dict[str, float]:
    """Return {column: match_ratio} for every probe under the contract threshold."""
    contract = contract or get_contract(source)
    probes = {c: re.compile(p) for c, p in contract.get("probes", {}).items()}
    if not probes:
        return {}
    hits = dict.fromkeys(probes, 0)
    n = 0
    for n, row in enumerate(rows, start=1):
        for col, rx in probes.items():
            if rx.fullmatch(str(row.get(col) if row.get(col) is not None else "").strip()):
                hits[col] += 1
        if n >= limit:
            break
    if n == 0:
        return {}
    threshold = load_contracts()["min_match_ratio"]
    return {c: round(h / n, 4) for c, h in hits.items() if h / n < threshold}


def spread_sample(rows: Iterable[dict[str, Any]], total: int, k: int = 2000) -> Iterator[dict[str, Any]]:
    """Every n-th row so probes see the whole file, not only its head (drift may start mid-file)."""
    step = max(1, total // k)
    return (r for i, r in enumerate(rows) if i % step == 0)


_UTF8_MULTIBYTE = re.compile(rb"[\xc2-\xf4][\x80-\xbf]+")


def check_encoding(source: str, raw: bytes) -> None:
    """Detect a silent encoding switch: a latin-1/cp1252 source whose non-ASCII bytes now decode as UTF-8."""
    declared = get_contract(source).get("encoding", "utf-8").lower().replace("_", "-")
    if declared in ("utf-8", "utf8"):
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            if exc.start <= len(raw) - 4:  # not just a truncated multibyte tail
                raise SchemaDriftError(DriftDiff(source=source, failed_probes={"__encoding__(not utf-8)": 0.0})) from exc
        return
    non_ascii = sum(b > 0x7F for b in raw)
    if non_ascii < 20:
        return
    multibyte = sum(len(m.group(0)) for m in _UTF8_MULTIBYTE.finditer(raw))
    try:
        raw.decode("utf-8")
        decodes = True
    except UnicodeDecodeError as exc:
        decodes = exc.start > len(raw) - 4  # truncated sample tail
    if decodes and multibyte >= 0.9 * non_ascii:
        diff = DriftDiff(source=source, failed_probes={"__encoding__(utf-8 instead of " + declared + ")": 0.0})
        raise SchemaDriftError(diff)


def validate(source: str, observed_columns: Sequence[str], sample_rows: Iterable[dict[str, Any]] = ()) -> str:
    """Raise SchemaDriftError on drift; return the contract hash on success (stored in ingestion_runs)."""
    diff = diff_columns(source, observed_columns)
    if diff.ok:
        diff.failed_probes = probe_rows(source, sample_rows)
    if not diff.ok:
        raise SchemaDriftError(diff)
    return contract_hash(source)
