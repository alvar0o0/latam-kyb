"""Channel-agnostic KYB service used by the REST API, the MCP server and the Apify actor."""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from kyb import db
from kyb.connectors.base import row_to_record
from kyb.privacy import assert_record_clean
from kyb.validators import CO_CLEAN_INPUT_RE, check_tax_id, nit_check_digit

COUNTRIES = ("BR", "CO", "MX", "CL")
MAX_BATCH = 100
MAX_SEARCH = 100


class InvalidInput(ValueError):
    pass


@dataclass
class Lookup:
    status: str  # found | not_found | invalid
    country: str
    tax_id: str
    tax_id_formatted: str = ""
    tax_id_valid_checksum: bool = False
    record: dict[str, Any] | None = None
    reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        if self.status == "found":
            return self.record  # type: ignore[return-value]
        out = {"country": self.country, "tax_id": self.tax_id, "tax_id_formatted": self.tax_id_formatted,
               "tax_id_valid_checksum": self.tax_id_valid_checksum}
        if self.reason:
            out["reason"] = self.reason
        return out


class KybService:
    """Read-only DuckDB access with one cursor per thread (DuckDB connections are not thread-safe)."""

    def __init__(self, db_path: Path | str | None = None):
        self.db_path = Path(db_path or os.environ.get("KYB_DB_PATH") or db.DB_PATH)
        self._con: duckdb.DuckDBPyConnection | None = None
        self._local = threading.local()
        self._lock = threading.Lock()

    @property
    def available(self) -> bool:
        return self.db_path.exists()

    def _file_id(self) -> tuple[int, int]:
        st = self.db_path.stat()
        return st.st_ino, st.st_mtime_ns

    def cursor(self) -> duckdb.DuckDBPyConnection:
        """Thread-local cursor; transparently reconnects after a blue/green swap (`ingest --swap` replaces the file)."""
        file_id = self._file_id()
        with self._lock:
            if self._con is None or file_id != getattr(self, "_opened_id", None):
                if self._con is not None:
                    self._con.close()
                self._con = db.connect(self.db_path, read_only=True)
                self._opened_id = file_id
                self._generation = getattr(self, "_generation", 0) + 1
        cur = getattr(self._local, "cur", None)
        if cur is None or getattr(self._local, "gen", None) != self._generation:
            cur = self._local.cur = self._con.cursor()
            self._local.gen = self._generation
        return cur

    # ------------------------------------------------------------------ normalisation
    @staticmethod
    def normalize(country: str, raw_tax_id: str) -> tuple[str, str, bool, bool]:
        """-> (tax_id, formatted, structurally_valid, checksum_valid). CO accepts NIT with or without DV."""
        country = (country or "").strip().upper()
        if country not in COUNTRIES:
            raise InvalidInput(f"country must be one of {COUNTRIES}")
        raw = str(raw_tax_id or "").strip()
        if country == "CO" and CO_CLEAN_INPUT_RE.fullmatch(raw):
            digits = "".join(ch for ch in raw if ch.isdigit()).lstrip("0")
            if len(digits) == 9 and "-" not in raw:  # legal-entity NIT body without DV -> compute it
                raw = digits + nit_check_digit(digits)
        chk = check_tax_id(country, raw)
        return chk.tax_id, chk.tax_id_formatted, chk.structurally_valid, chk.checksum_valid

    # ------------------------------------------------------------------ operations
    def lookup(self, country: str, tax_id: str) -> Lookup:
        try:
            tid, fmt, ok, checksum = self.normalize(country, tax_id)
        except InvalidInput as exc:
            return Lookup("invalid", str(country).upper(), str(tax_id), reason=str(exc))
        country = country.strip().upper()
        if not ok:
            return Lookup("invalid", country, tid, fmt, False, reason="malformed tax id for country")
        row = db.get_company(self.cursor(), country, tid)
        if row is None:
            return Lookup("not_found", country, tid, fmt, checksum)
        return Lookup("found", country, tid, fmt, checksum, record=self._serve(row))

    def batch(self, items: list[dict[str, str]]) -> dict[str, list[dict[str, Any]]]:
        if len(items) > MAX_BATCH:
            raise InvalidInput(f"batch limited to {MAX_BATCH} items")
        out: dict[str, list[dict[str, Any]]] = {"found": [], "not_found": [], "invalid": []}
        normalized: list[tuple[str, str, str, bool]] = []
        for it in items:
            try:
                tid, fmt, ok, checksum = self.normalize(it.get("country", ""), it.get("tax_id", ""))
            except InvalidInput as exc:
                out["invalid"].append({**it, "reason": str(exc)})
                continue
            if not ok:
                out["invalid"].append({"country": it["country"].upper(), "tax_id": tid, "reason": "malformed tax id for country"})
                continue
            normalized.append((it["country"].strip().upper(), tid, fmt, checksum))
        hits = db.get_many(self.cursor(), [(c, t) for c, t, _, _ in normalized])
        for c, t, fmt, checksum in normalized:
            if (c, t) in hits:
                out["found"].append(self._serve(hits[(c, t)]))
            else:
                out["not_found"].append({"country": c, "tax_id": t, "tax_id_formatted": fmt, "tax_id_valid_checksum": checksum})
        return out

    def search(self, *, country: str | None = None, q: str | None = None, industry: str | None = None,
               risk: str | None = None, status: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
        if country and country.upper() not in COUNTRIES:
            raise InvalidInput(f"country must be one of {COUNTRIES}")
        if risk and risk.upper() not in ("LOW", "MEDIUM", "HIGH"):
            raise InvalidInput("risk must be LOW, MEDIUM or HIGH")
        limit = max(1, min(int(limit), MAX_SEARCH))
        rows = db.search(self.cursor(), country=country.upper() if country else None, q=q, industry=industry,
                         risk=risk.upper() if risk else None, status=status.upper() if status else None, limit=limit)
        return [self._serve(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        cur = self.cursor()
        gen = self._generation
        cached = getattr(self, "_stats_cache", None)
        if cached is not None and cached[0] == gen:
            return cached[1]
        out = db.stats(cur)
        out["latest_runs"] = {
            r["country"]: {k: r[k] for k in ("status", "started_at", "rows_loaded", "rows_blocked_privacy",
                                             "rows_redacted_privacy", "data_as_of")}
            for r in db.latest_runs(cur)
        }
        self._stats_cache = (gen, out)
        return out

    @staticmethod
    def _serve(row: dict[str, Any]) -> dict[str, Any]:
        """Validate against the canonical Pydantic contract and run the response-level privacy gate."""
        assert_record_clean(row)
        return row_to_record(row).model_dump(mode="json")
