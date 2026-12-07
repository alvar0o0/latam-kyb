"""DuckDB storage: `companies` (PK country+tax_id) + `ingestion_runs` audit log, atomic per-country reload."""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from kyb.connectors.base import CANONICAL_SCHEMA

DATA_DIR = Path(__file__).resolve().parents[2] / "data"
DB_PATH = DATA_DIR / "kyb.duckdb"

_SQL_TYPES = {pl.Utf8: "VARCHAR", pl.Boolean: "BOOLEAN", pl.Date: "DATE"}


def _sql_type(dtype: pl.DataType) -> str:
    if isinstance(dtype, pl.Datetime):
        return "TIMESTAMPTZ"
    return _SQL_TYPES[dtype]  # type: ignore[index]


COMPANY_COLUMNS = list(CANONICAL_SCHEMA)
COMPANIES_DDL = (
    "CREATE TABLE IF NOT EXISTS companies (\n  "
    + ",\n  ".join(f"{c} {_sql_type(t)}{' NOT NULL' if c in ('country', 'tax_id', 'legal_name') else ''}" for c, t in CANONICAL_SCHEMA.items())
    + ",\n  PRIMARY KEY (country, tax_id)\n)"
)
RUNS_DDL = """
CREATE TABLE IF NOT EXISTS ingestion_runs (
  run_id VARCHAR, country VARCHAR, mode VARCHAR, status VARCHAR,
  started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ, duration_s DOUBLE,
  rows_read BIGINT, rows_blocked_privacy BIGINT, rows_redacted_privacy BIGINT, rows_pii_scrubbed BIGINT,
  rows_loaded BIGINT, bytes_downloaded BIGINT, data_as_of DATE,
  contract_hashes JSON, sources JSON, notes JSON, error VARCHAR
)"""


def connect(path: Path | str | None = None, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = Path(path or DB_PATH)
    if read_only:
        con = duckdb.connect(str(path), read_only=True)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(str(path))
        init_schema(con)
    con.execute("SET TimeZone = 'UTC'")  # SPEC: ingested_at served as ISO-8601 UTC regardless of host TZ
    return con


def init_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(COMPANIES_DDL)
    con.execute(RUNS_DDL)


def load_country(con: duckdb.DuckDBPyConnection, country: str, frame: pl.DataFrame, staging_dir: Path | None = None) -> int:
    """Atomic swap of one country's rows: Parquet staging -> DELETE + INSERT inside one transaction."""
    if set(frame["country"].unique()) - {country}:
        raise ValueError(f"frame for {country} contains other countries")
    staging = (staging_dir or DATA_DIR) / f"staging_{country}.parquet"
    staging.parent.mkdir(parents=True, exist_ok=True)
    frame.select(COMPANY_COLUMNS).sort("tax_id").write_parquet(staging)
    cols = ", ".join(COMPANY_COLUMNS)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM companies WHERE country = ?", [country])
        con.execute(f"INSERT INTO companies ({cols}) SELECT {cols} FROM read_parquet(?)", [str(staging)])
        loaded = con.execute("SELECT count(*) FROM companies WHERE country = ?", [country]).fetchone()[0]  # type: ignore[index]
        if loaded != frame.height:
            raise RuntimeError(f"{country}: staged {frame.height} rows but table has {loaded}")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        staging.unlink(missing_ok=True)
    return int(loaded)


def record_run(con: duckdb.DuckDBPyConnection, run: dict[str, Any]) -> None:
    cols = [r[0] for r in con.execute("DESCRIBE ingestion_runs").fetchall()]
    values = [json.dumps(run.get(c), default=str, ensure_ascii=False) if c in ("contract_hashes", "sources", "notes") else run.get(c) for c in cols]
    con.execute(f"INSERT INTO ingestion_runs VALUES ({', '.join('?' * len(cols))})", values)


# ----------------------------------------------------------------------------- queries
def _rows(cur: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    names = [d[0] for d in cur.description]  # type: ignore[union-attr]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def get_company(con: duckdb.DuckDBPyConnection, country: str, tax_id: str) -> dict[str, Any] | None:
    rows = _rows(con.execute("SELECT * FROM companies WHERE country = ? AND tax_id = ?", [country, tax_id]))
    return rows[0] if rows else None


def get_many(con: duckdb.DuckDBPyConnection, pairs: Iterable[tuple[str, str]]) -> dict[tuple[str, str], dict[str, Any]]:
    pairs = list(pairs)
    if not pairs:
        return {}
    values = ", ".join("(?, ?)" for _ in pairs)
    params = [x for p in pairs for x in p]
    rows = _rows(con.execute(f"SELECT c.* FROM companies c JOIN (VALUES {values}) q(country, tax_id) USING (country, tax_id)", params))
    return {(r["country"], r["tax_id"]): r for r in rows}


def search(con: duckdb.DuckDBPyConnection, *, country: str | None = None, q: str | None = None, industry: str | None = None,
           risk: str | None = None, status: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
    where, params = ["1=1"], []
    if country:
        where.append("country = ?"), params.append(country)
    if q:
        where.append("(legal_name ILIKE ? OR trade_name ILIKE ? OR tax_id = ?)")
        params += [f"%{q}%", f"%{q}%", q.upper()]
    if industry:
        where.append("(industry_code LIKE ? OR industry_description ILIKE ?)")
        params += [f"{industry}%", f"%{industry}%"]
    if risk:
        where.append("risk_score = ?"), params.append(risk)
    if status:
        where.append("status = ?"), params.append(status)
    sql = f"SELECT * FROM companies WHERE {' AND '.join(where)} ORDER BY (tax_id = ?) DESC, legal_name LIMIT ?"
    return _rows(con.execute(sql, params + [(q or "").upper(), int(limit)]))


def stats(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    per_country = _rows(con.execute(
        "SELECT country, count(*) AS companies, max(data_as_of) AS data_as_of, max(ingested_at) AS ingested_at, "
        "count(*) FILTER (WHERE privacy_redacted) AS privacy_redacted FROM companies GROUP BY 1 ORDER BY 1"))
    risk = _rows(con.execute("SELECT country, risk_score, count(*) AS n FROM companies GROUP BY 1, 2 ORDER BY 1, 2"))
    out: dict[str, Any] = {"total_companies": sum(r["companies"] for r in per_country), "countries": {}}
    for r in per_country:
        out["countries"][r["country"]] = {**{k: v for k, v in r.items() if k != "country"}, "risk_score": {}}
    for r in risk:
        out["countries"][r["country"]]["risk_score"][r["risk_score"]] = r["n"]
    return out


def latest_runs(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    return _rows(con.execute(
        "SELECT * FROM ingestion_runs QUALIFY row_number() OVER (PARTITION BY country ORDER BY started_at DESC) = 1 ORDER BY country"))
