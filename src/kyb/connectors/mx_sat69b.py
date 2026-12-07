"""MX — SAT "Listado completo 69-B" (EFOS: companies invoicing simulated operations).

Real-file quirks handled here:
* cp1252 encoding, 2 preamble rows before the header (legal disclaimer + title) — header row is located
  by content, not by index; header cells may contain line breaks.
* Personas físicas (13-char RFC) and morales (12-char RFC) mixed -> only morales survive the firewall.
* The full file is always downloaded (≈4.5 MB) even in --sample mode.
"""

from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime
from pathlib import Path

import polars as pl

from kyb import contracts, fetch
from kyb.connectors.base import ConnectorResult, Mode, SourceStat, finalize, flag, raw_dir
from kyb.privacy import ACTION_COL, mx_action_expr
from kyb.validators import normalize_rfc, rfc_check_digit, rfc_date, RFC_MORAL_RE

SOURCE = "mx_sat_69b"
URL = contracts.get_contract(SOURCE)["url"]
SOURCE_NAME = "SAT México — Listado completo Art. 69-B CFF"

_MONTHS = {m: i for i, m in enumerate(
    ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"], 1)}

# situación -> (flag suffix, severity, DOF publication column, SAT page publication column, description)
SITUATIONS = {
    "DEFINITIVO": ("HIGH", "Publicación DOF definitivos", "Publicación página SAT definitivos",
                   "SAT 69-B DEFINITIVO: confirmed as invoicing simulated operations (EFOS); its CFDIs have no tax effect."),
    "PRESUNTO": ("MEDIUM", "Publicación DOF presuntos", "Publicación página SAT presuntos",
                 "SAT 69-B PRESUNTO: presumed to invoice non-existent operations; proceeding still open."),
    "DESVIRTUADO": ("LOW", "Publicación DOF desvirtuados", "Publicación página SAT desvirtuados",
                    "SAT 69-B DESVIRTUADO: taxpayer rebutted the presumption before the SAT."),
    "SENTENCIA_FAVORABLE": ("LOW", "Publicación DOF sentencia favorable", "Publicación página SAT sentencia favorable",
                            "SAT 69-B SENTENCIA FAVORABLE: court ruling in favour of the taxpayer after listing."),
}


def _norm_situation(raw: str) -> str:
    return re.sub(r"\s+", "_", raw.strip().upper())


def _parse_dmy(raw: str | None) -> date | None:
    m = re.search(r"(\d{2})/(\d{2})/(\d{4})", raw or "")
    if not m:
        return None
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
    except ValueError:
        return None


def parse_data_as_of(preamble: str) -> date | None:
    m = re.search(r"actualizada al (\d{1,2}) de (\w+) de (\d{4})", preamble, re.IGNORECASE)
    if not m or m.group(2).lower() not in _MONTHS:
        return None
    return date(int(m.group(3)), _MONTHS[m.group(2).lower()], int(m.group(1)))


def decode(raw: bytes) -> tuple[str, str]:
    for enc in ("cp1252", "latin-1"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    raise AssertionError("latin-1 never fails")


def parse(raw: bytes) -> tuple[pl.DataFrame, dict]:
    """Bytes of the official CSV -> classified canonical-ish frame + parse stats. Pure function (testable)."""
    text, encoding = decode(raw)
    rows = list(csv.reader(io.StringIO(text)))
    header_idx = next((i for i, r in enumerate(rows[:20]) if len(r) > 3 and r[0].strip() == "No"), None)
    if header_idx is None:
        raise contracts.SchemaDriftError(contracts.DriftDiff(source=SOURCE, missing=["<header row starting with 'No'>"]))
    header = [re.sub(r"\s+", " ", h).strip() for h in rows[header_idx]]
    records = [dict(zip(header, r)) for r in rows[header_idx + 1 :] if len(r) > 1 and r[1].strip()]
    chash = contracts.validate(SOURCE, header, contracts.spread_sample(records, len(records)))
    contracts.check_encoding(SOURCE, raw)
    preamble = " ".join(" ".join(r) for r in rows[:header_idx])

    merged: dict[str, dict] = {}  # one RFC may be listed in several 69-B episodes -> union of flags
    unknown_situations: set[str] = set()
    for rec in records:
        rfc = normalize_rfc(rec["RFC"])
        situation = _norm_situation(rec["Situación del contribuyente"])
        if situation in SITUATIONS:
            sev, dof_col, sat_col, desc = SITUATIONS[situation]
            src_date = _parse_dmy(rec.get(dof_col)) or _parse_dmy(rec.get(sat_col))
            new_flag = flag(f"MX_SAT_69B_{situation}", sev, desc, src_date)
        else:
            unknown_situations.add(situation)
            new_flag = flag("MX_SAT_69B_LISTED", "MEDIUM", f"SAT 69-B listed with unmapped situation `{situation}`.")
        if rfc in merged:
            entry = merged[rfc]
            if new_flag not in entry["flags"]:
                entry["flags"].append(new_flag)
            if situation not in entry["situations"]:
                entry["situations"].append(situation)
            continue
        is_moral = bool(RFC_MORAL_RE.fullmatch(rfc))
        merged[rfc] = {
            "rfc": rfc,
            "tax_id": rfc,
            "tax_id_formatted": rfc,
            "tax_id_valid_checksum": is_moral and rfc_date(rfc) is not None and rfc_check_digit(rfc) == rfc[-1],
            "legal_name": re.sub(r"\s+", " ", rec["Nombre del Contribuyente"]).strip(),
            "status": "UNKNOWN",
            "incorporation_date": rfc_date(rfc) if is_moral else None,
            "flags": [new_flag],
            "situations": [situation],
        }
    out = [
        {
            **{k: v for k, v in e.items() if k not in ("flags", "situations")},
            "status_raw": "SAT 69-B: " + " | ".join(e["situations"]),
            "tax_risk_flags": json.dumps(sorted(e["flags"], key=lambda f: f["source_date"] or ""), ensure_ascii=False),
        }
        for e in merged.values()
    ]
    df = pl.DataFrame(out, infer_schema_length=None).with_columns(mx_action_expr("rfc").alias(ACTION_COL)).drop("rfc")
    stats = {
        "encoding": encoding,
        "header_row_index": header_idx,
        "rows": len(records),
        "rfc_12": int((df[ACTION_COL] == "ALLOW").sum()),
        "rfc_other": int((df[ACTION_COL] == "BLOCK").sum()),
        "rfc_listed_multiple_times": len(records) - len(merged),
        "situations": dict(pl.Series([_norm_situation(r["Situación del contribuyente"]) for r in records]).value_counts().iter_rows()),
        "unknown_situations": sorted(unknown_situations),
        "data_as_of": parse_data_as_of(preamble),
        "contract_hash": chash,
    }
    return df, stats


def run(mode: Mode = "sample", refresh: bool = False) -> ConnectorResult:
    dest: Path = raw_dir("MX") / "Listado_Completo_69-B.csv"
    before = fetch.METER.local_used()
    fetch.download(URL, dest, refresh=refresh)
    meta = fetch.read_meta(dest)
    df, st = parse(dest.read_bytes())
    as_of = st["data_as_of"] or datetime.strptime(meta["fetched_at"][:10], "%Y-%m-%d").date()
    frame = finalize(df, country="MX", source_name=SOURCE_NAME, source_url=URL, data_as_of=as_of)
    src = SourceStat("Listado_Completo_69-B.csv", URL, fetch.METER.local_used() - before, dest.stat().st_size, st["rows"], True,
                     f"encoding={st['encoding']}, header_row={st['header_row_index']}, fetched_at={meta.get('fetched_at')}")
    notes = [f"MX rows={st['rows']} morales(12)={st['rfc_12']} fisicas/other={st['rfc_other']} multi_episode_rows_merged={st['rfc_listed_multiple_times']}",
             f"situations={st['situations']}"]
    if st["unknown_situations"]:
        notes.append(f"UNMAPPED situations: {st['unknown_situations']}")
    return ConnectorResult("MX", frame, st["rows"], as_of, {SOURCE: st["contract_hash"]}, [src], notes)
