"""CO — RUES "Personas Naturales, Personas Jurídicas y ESAL" (datos.gov.co Socrata `c82u-588k`).

* Schema-drift check against the live Socrata view metadata (`/api/views/c82u-588k.json`).
* Data minimisation at the source: `$select` only lists non-personal columns (never the legal
  representative's name/cédula) and `$where` already excludes `PERSONA NATURAL`; the firewall then
  re-checks organización + categoría + clase de identificación on every row.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import polars as pl

from kyb import contracts, fetch
from kyb.connectors.base import ConnectorResult, Mode, SourceStat, clean_str, finalize, flag, raw_dir
from kyb.privacy import ACTION_COL, CO_FORBIDDEN_COLUMNS, co_action_expr
from kyb.validators import format_nit, is_valid_nit, nit_check_digit

SOURCE = "co_rues"
URL = contracts.get_contract(SOURCE)["url"]
VIEW_URL = "https://www.datos.gov.co/api/views/c82u-588k.json"
SOURCE_NAME = "RUES / Confecámaras — datos.gov.co c82u-588k"
SELECT_COLUMNS = [c for c in contracts.get_contract(SOURCE)["columns"] if c not in CO_FORBIDDEN_COLUMNS]
WHERE_PJ = "organizacion_juridica != 'PERSONA NATURAL' AND clase_identificacion = 'NIT'"
# Real quirk: RUES uses nit='0' / NULL as placeholder for entities without NIT -> not KYB-addressable.
WHERE_HAS_NIT = "nit IS NOT NULL AND nit != '0'"
SAMPLE_PAGES = (("estado_matricula = 'ACTIVA'", 7000), ("estado_matricula != 'ACTIVA'", 3000))
FULL_PAGE = 50_000

STATUS_MAP = {"ACTIVA": "ACTIVE", "INACTIVA": "INACTIVE", "CANCELADA": "DISSOLVED"}


def map_status(raw: str | None) -> str:
    r = (raw or "").strip().upper().replace("MATRICULA", "MATRÍCULA")
    if r in STATUS_MAP:
        return STATUS_MAP[r]
    if r.startswith("MATRÍCULA NUEVA"):  # re-registered in a new chamber after moving domicile
        return "ACTIVE"
    if "TRASLADO DE DOMICILIO" in r:  # this chamber's record closed; the entity lives on elsewhere
        return "INACTIVE"
    if r.startswith("MATRÍCULA CANCELADA") and ("1429" in r or "FUSI" in r):
        return "DISSOLVED"
    return "UNKNOWN"


_STATUS_PRIORITY = {"ACTIVE": 0, "INACTIVE": 1, "SUSPENDED": 1, "UNKNOWN": 2, "DISSOLVED": 3}


def _ymd(raw: str | None) -> date | None:
    s = (raw or "").strip()[:8]
    if len(s) != 8 or not s.isdigit() or s.startswith("0000") or s == "99991231":
        return None
    try:
        return date(int(s[:4]), int(s[4:6]), int(s[6:]))
    except ValueError:
        return None


def _flags(row: dict, as_of: date) -> list[dict]:
    flags = []
    status = map_status(row.get("estado_matricula"))
    if "TRASLADO DE DOMICILIO" in (row.get("estado_matricula") or "").upper():
        flags.append(flag("CO_TRASLADO_DOMICILIO", "INFO", "RUES: registration moved to another chamber of commerce.", _ymd(row.get("fecha_cancelacion"))))
    elif status == "DISSOLVED":
        flags.append(flag("CO_MATRICULA_CANCELADA", "MEDIUM", f"RUES: commercial registration cancelled ({row.get('estado_matricula')}).",
                          _ymd(row.get("fecha_cancelacion"))))
    due_year = as_of.year if as_of.month > 3 else as_of.year - 1  # renewal deadline: 31 March
    last = (row.get("ultimo_ano_renovado") or "").strip()
    if status == "ACTIVE" and last.isdigit() and 1900 < int(last) < due_year:
        flags.append(flag("CO_RENOVACION_VENCIDA", "LOW", f"RUES: active registration last renewed in {last} (renewal due {due_year}).", None))
    if not row["_dv_ok"]:
        flags.append(flag("CO_NIT_DV_INVALIDO", "MEDIUM", "NIT check digit published by RUES does not match the DIAN algorithm.", None))
    return flags


def parse(rows: list[dict], as_of: date) -> pl.DataFrame:
    """Socrata JSON rows -> classified canonical-ish frame. Pure function (testable)."""
    leaked = CO_FORBIDDEN_COLUMNS.intersection(k for r in rows for k in r)
    if leaked:  # Never trust the source: drop personal columns even if Socrata returned them.
        rows = [{k: v for k, v in r.items() if k not in CO_FORBIDDEN_COLUMNS} for r in rows]
    prepared = []
    for r in rows:
        nit = "".join(ch for ch in (r.get("nit") or r.get("numero_identificacion") or "") if ch.isdigit()).lstrip("0")
        dv = (r.get("digito_verificacion") or "").strip()
        if not nit:
            continue
        given = f"{nit}{dv}" if dv.isdigit() else None
        tax_id = given or f"{nit}{nit_check_digit(nit) if len(nit) <= 15 else ''}"
        r = {**r, "_tax_id": tax_id, "_dv_ok": bool(given and is_valid_nit(given))}
        r["_flags"] = json.dumps(_flags(r, as_of), ensure_ascii=False)
        prepared.append(r)
    cols = sorted({k for r in prepared for k in r})
    df = pl.DataFrame([{c: r.get(c) for c in cols} for r in prepared], infer_schema_length=None)
    for c in ("organizacion_juridica", "clase_identificacion", "categoria_matricula", "sigla", "cod_ciiu_act_econ_pri", "camara_comercio"):
        if c not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(c))
    ciiu = clean_str("cod_ciiu_act_econ_pri")
    return df.with_columns(co_action_expr().alias(ACTION_COL)).select(
        pl.col("_tax_id").alias("tax_id"),
        pl.col("_tax_id").map_elements(format_nit, return_dtype=pl.Utf8).alias("tax_id_formatted"),
        pl.col("_dv_ok").alias("tax_id_valid_checksum"),
        clean_str("razon_social").alias("legal_name"),
        clean_str("sigla").alias("trade_name"),
        pl.col("estado_matricula").map_elements(map_status, return_dtype=pl.Utf8).alias("status"),
        pl.col("estado_matricula").fill_null("").alias("status_raw"),
        pl.col("fecha_matricula").map_elements(_ymd, return_dtype=pl.Date).alias("incorporation_date"),
        pl.when(ciiu.is_in(["9999", "0000", "0"])).then(None).otherwise(ciiu).alias("industry_code"),
        clean_str("camara_comercio").alias("city"),
        pl.col("_flags").alias("tax_risk_flags"),
        pl.col(ACTION_COL),
    ).filter(pl.col("legal_name").is_not_null()).sort(
        pl.col("status").replace_strict(_STATUS_PRIORITY, default=2), pl.col("incorporation_date"), descending=[False, True], nulls_last=True
    )  # finalize() keeps the first row per NIT -> the active / most recent registration wins


def _check_live_schema() -> tuple[str, date, list[str]]:
    view = fetch.get_json(VIEW_URL)
    fields = [c["fieldName"] for c in view["columns"]]  # type: ignore[index]
    as_of = datetime.fromtimestamp(view["rowsUpdatedAt"], UTC).date()  # type: ignore[index]
    return contracts.validate(SOURCE, fields), as_of, fields


def run(mode: Mode = "sample", refresh: bool = False) -> ConnectorResult:
    before = fetch.METER.local_used()
    chash, as_of, _fields = _check_live_schema()
    rows: list[dict] = []
    pages = SAMPLE_PAGES if mode == "sample" else ((None, None),)
    for extra_where, limit in pages:
        where = f"{WHERE_PJ} AND {WHERE_HAS_NIT}" + (f" AND {extra_where}" if extra_where else "")
        offset = 0
        while True:
            page_limit = limit or FULL_PAGE
            batch = fetch.get_json(URL, {"$select": ",".join(SELECT_COLUMNS), "$where": where, "$order": "fecha_actualizacion DESC,:id",
                                         "$limit": page_limit, "$offset": offset})
            rows.extend(batch)  # type: ignore[arg-type]
            if limit or len(batch) < page_limit:  # type: ignore[arg-type]
                break
            offset += page_limit
    contracts.validate(SOURCE, SELECT_COLUMNS, contracts.spread_sample(rows, len(rows)))  # value probes on real rows
    no_nit = fetch.get_json(URL, {"$select": "count(*)", "$where": f"{WHERE_PJ} AND NOT ({WHERE_HAS_NIT})"})
    snapshot = raw_dir("CO") / f"rues_{mode}.json"
    snapshot.write_text(json.dumps({"fetched_at": datetime.now(UTC).isoformat(), "rows": rows}, ensure_ascii=False))
    df = parse(rows, as_of)
    frame = finalize(df, country="CO", source_name=SOURCE_NAME, source_url=URL, data_as_of=as_of)
    src = SourceStat("c82u-588k (SoQL)", URL, fetch.METER.local_used() - before, None, len(rows), mode == "full",
                     f"$where={WHERE_PJ}; pages={pages}")
    return ConnectorResult("CO", frame, len(rows), as_of, {SOURCE: chash}, [src],
                           [f"CO rows={len(rows)} unique_tax_ids={frame.height} rowsUpdatedAt={as_of}",
                            f"CO legal entities without NIT in whole dataset (nit NULL or '0', excluded): {no_nit[0]['count']}"])  # type: ignore[index]
