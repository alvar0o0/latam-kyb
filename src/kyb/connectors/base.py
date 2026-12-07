"""Shared connector plumbing: canonical frame layout, result container and record conversion."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Literal

import polars as pl

from kyb.fetch import RAW_DIR
from kyb.models import LatAmCompanyRecord
from kyb.privacy import ACTION_COL

Mode = Literal["sample", "full"]

CANONICAL_SCHEMA: dict[str, pl.DataType] = {
    "country": pl.Utf8,
    "tax_id": pl.Utf8,
    "tax_id_formatted": pl.Utf8,
    "tax_id_valid_checksum": pl.Boolean,
    "entity_type": pl.Utf8,
    "legal_name": pl.Utf8,
    "trade_name": pl.Utf8,
    "status": pl.Utf8,
    "status_raw": pl.Utf8,
    "incorporation_date": pl.Date,
    "industry_code": pl.Utf8,
    "industry_description": pl.Utf8,
    "city": pl.Utf8,
    "state_region": pl.Utf8,
    "corporate_address": pl.Utf8,
    "tax_risk_flags": pl.Utf8,  # JSON array of TaxRiskFlag
    "risk_score": pl.Utf8,
    "privacy_redacted": pl.Boolean,
    "source_name": pl.Utf8,
    "source_url": pl.Utf8,
    "data_as_of": pl.Date,
    "ingested_at": pl.Datetime("us", "UTC"),
}
CANONICAL_COLUMNS = list(CANONICAL_SCHEMA)


@dataclass
class SourceStat:
    name: str
    url: str
    bytes_downloaded: int
    full_size_bytes: int | None = None
    rows: int = 0
    complete: bool = True
    note: str = ""


@dataclass
class ConnectorResult:
    country: str
    frame: pl.DataFrame  # canonical columns + `_privacy_action`
    rows_read: int
    data_as_of: date
    contract_hashes: dict[str, str]
    sources: list[SourceStat] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def raw_dir(country: str) -> Path:
    d = RAW_DIR / country
    d.mkdir(parents=True, exist_ok=True)
    return d


def clean_str(col: str) -> pl.Expr:
    """Trim, collapse inner whitespace, empty -> null."""
    e = pl.col(col).cast(pl.Utf8).str.strip_chars().str.replace_all(r"\s+", " ")
    return pl.when(e == "").then(None).otherwise(e)


_MOJIBAKE = re.compile("[ÃÂ][\x80-\xbf]")


def fix_double_utf8(text: str | None) -> str | None:
    """Repair names stored double-encoded at the source (UTF-8 bytes re-read as latin-1), only if reversible."""
    if not text or not _MOJIBAKE.search(text):
        return text
    try:
        return text.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        return text


def risk_score_expr(flags_json: str = "tax_risk_flags") -> pl.Expr:
    f = pl.col(flags_json)
    return (
        pl.when(f.str.contains('"severity": ?"HIGH"'))
        .then(pl.lit("HIGH"))
        .when(f.str.contains('"severity": ?"MEDIUM"'))
        .then(pl.lit("MEDIUM"))
        .otherwise(pl.lit("LOW"))
    )


def flag(code: str, severity: str, description: str, source_date: date | str | None = None) -> dict:
    return {"code": code, "severity": severity, "description": description, "source_date": str(source_date) if source_date else None}


def finalize(df: pl.DataFrame, *, country: str, source_name: str, source_url: str, data_as_of: date) -> pl.DataFrame:
    """Fill defaults, derive risk_score, enforce column order/types. Keeps `_privacy_action`."""
    now = datetime.now(UTC)
    defaults: dict[str, pl.Expr] = {
        "country": pl.lit(country),
        "entity_type": pl.lit("LEGAL_ENTITY"),
        "tax_risk_flags": pl.lit("[]"),
        "privacy_redacted": pl.lit(False),
        "source_name": pl.lit(source_name),
        "source_url": pl.lit(source_url),
        "data_as_of": pl.lit(data_as_of),
        "ingested_at": pl.lit(now),
        "status": pl.lit("UNKNOWN"),
        "status_raw": pl.lit(""),
    }
    missing = [defaults.get(c, pl.lit(None)).alias(c) for c in CANONICAL_COLUMNS if c not in df.columns and c != "risk_score"]
    df = df.with_columns(missing).with_columns(risk_score=risk_score_expr())
    cols = [pl.col(c).cast(t) for c, t in CANONICAL_SCHEMA.items()]
    if ACTION_COL in df.columns:
        cols.append(pl.col(ACTION_COL))
    return df.select(cols).unique(subset=["tax_id"], keep="first", maintain_order=True)


def _as_utc(value: datetime | str) -> datetime | str:
    """SPEC: ISO-8601 UTC. DuckDB returns TIMESTAMPTZ in the session/host time zone (e.g. America/Santiago)."""
    return value.astimezone(UTC) if isinstance(value, datetime) and value.tzinfo else value


def row_to_record(row: dict) -> LatAmCompanyRecord:
    """Canonical frame/DB row -> validated Pydantic record."""
    data = {k: v for k, v in row.items() if k in CANONICAL_SCHEMA}
    flags = data.pop("tax_risk_flags") or "[]"
    data["tax_risk_flags"] = json.loads(flags) if isinstance(flags, str) else flags
    data["provenance"] = {
        "source_name": data.pop("source_name"),
        "source_url": data.pop("source_url"),
        "data_as_of": data.pop("data_as_of"),
        "ingested_at": _as_utc(data.pop("ingested_at")),
    }
    return LatAmCompanyRecord.model_validate(data)
