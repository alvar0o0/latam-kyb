"""CL — SII "Nómina de Personas Jurídicas" (PUB_NOMBRES_PJ + PUB_NOM_ACTECOS + PUB_NOM_DIRECCIONES).

Real-file quirks:
* PUB_NOMBRES_PJ.zip has 2 entries (subtype dictionary + names) and the names file is sorted by
  (COD_SUBTIPO, RUT) — "first N rows" would only contain LTDAs. --sample therefore downloads the whole
  names ZIP (52 MB) and keeps the 50,000 lowest-RUT legal entities across *all* subtypes.
* ACTECOS / DIRECCIONES are sorted by RUT globally (≈360/470 MB uncompressed): they are streamed only
  until the RUT passes the sample's max RUT.
* Rows < 50.000.000 and subtypes 311–315 ("SIN PER. JURIDICA": sucesiones, comunidades) are blocked.
"""

from __future__ import annotations

import io
import zipfile
from datetime import date, datetime
from email.utils import parsedate_to_datetime

import polars as pl

from kyb import contracts, fetch
from kyb.connectors.base import ConnectorResult, Mode, SourceStat, clean_str, finalize, fix_double_utf8, raw_dir
from kyb.privacy import ACTION_COL, cl_action_expr
from kyb.validators import format_rut, rut_check_digit

SOURCE_NAME = "SII Chile — Nómina de Personas Jurídicas"
URLS = {k: contracts.get_contract(k)["url"] for k in ("cl_sii_nombres", "cl_sii_actecos", "cl_sii_direcciones")}
SAMPLE_COMPANIES = 50_000
STREAM_CAP = 25_000_000  # hard cap per streamed file in sample mode (worst case stays < 150 MB total)


def _read_tsv(lines: list[bytes] | bytes, source: str) -> pl.DataFrame:
    blob = lines if isinstance(lines, bytes) else b"\n".join(lines)
    text = blob.decode(contracts.get_contract(source)["encoding"]).replace("\r", "")  # SII files are UTF-8
    header = text.split("\n", 1)[0].split("\t")
    df = pl.read_csv(io.StringIO(text), separator="\t", infer_schema=False, quote_char=None, truncate_ragged_lines=True)
    contracts.validate(source, header, contracts.spread_sample(df.iter_rows(named=True), df.height))
    contracts.check_encoding(source, blob[:2_000_000])
    return df


def _date_dmy(col: str) -> pl.Expr:
    return pl.col(col).str.strip_chars().str.to_date("%d-%m-%Y", strict=False)


def parse_names(names: pl.DataFrame, subtypes: pl.DataFrame, limit: int | None) -> pl.DataFrame:
    """Names + subtype dictionary -> classified frame of the `limit` lowest-RUT legal entities."""
    df = (
        names.with_columns(pl.col("RUT").cast(pl.Int64, strict=False).alias("rut_body"), pl.col("COD_SUBTIPO").str.strip_chars().alias("cod_subtipo"))
        .filter(pl.col("rut_body").is_not_null())
        .join(subtypes.select(pl.col("COD_SUBTIPO").str.strip_chars().alias("cod_subtipo"), "SUBTIPO", "TIPO"), on="cod_subtipo", how="left")
        .with_columns(cl_action_expr(name="RAZON_SOCIAL").alias(ACTION_COL))
        .sort("rut_body")
    )
    if limit:
        allowed = df.filter(pl.col(ACTION_COL) != "BLOCK").head(limit)
        max_rut = allowed["rut_body"].max() if allowed.height else 0
        df = df.filter(pl.col("rut_body") <= max_rut)  # keep blocked rows in range: firewall evidence
    return df


def pick_activity(actecos: pl.DataFrame) -> pl.DataFrame:
    """SII publishes no 'principal' flag: deterministic choice = oldest registered activity, then lowest code."""
    return (
        actecos.with_columns(pl.col("RUT").cast(pl.Int64, strict=False).alias("rut_body"), _date_dmy("FECHA").alias("_f"))
        .sort("rut_body", "_f", "CODIGO ACTIVIDAD", nulls_last=True)
        .group_by("rut_body", maintain_order=True)
        .agg(pl.first("CODIGO ACTIVIDAD").alias("industry_code"), pl.first("DESC. ACTIVIDAD ECONOMICA").alias("industry_description"),
             pl.len().alias("n_activities"))
    )


def pick_address(dirs: pl.DataFrame) -> pl.DataFrame:
    """Current (VIGENCIA='S') address, preferring DOMICILIO / CASA MATRIZ, most recent first."""
    pref = pl.when(pl.col("TIPO_DIRECCION").str.contains("DOMICILIO|MATRIZ")).then(0).otherwise(1)
    parts = [clean_str(c) for c in ("CALLE", "NUMERO", "BLOQUE", "DEPARTAMENTO")]
    return (
        dirs.filter(pl.col("VIGENCIA").str.strip_chars() == "S")
        .with_columns(pl.col("RUT").cast(pl.Int64, strict=False).alias("rut_body"), pref.alias("_p"),
                      pl.col("FECHA").str.to_date("%Y-%m-%d", strict=False).alias("_f"))
        .sort("rut_body", "_p", "_f", descending=[False, False, True], nulls_last=True)
        .group_by("rut_body", maintain_order=True)
        .agg(pl.first("CALLE"), pl.first("NUMERO"), pl.first("BLOQUE"), pl.first("DEPARTAMENTO"), pl.first("VILLA_POBLACION"),
             pl.first("CIUDAD"), pl.first("COMUNA"), pl.first("REGION"))
        .with_columns(pl.concat_str(parts, separator=" ", ignore_nulls=True).alias("_street"))
        .with_columns(
            pl.concat_str([pl.col("_street"), clean_str("VILLA_POBLACION"), clean_str("COMUNA")], separator=", ", ignore_nulls=True).alias("corporate_address"),
            pl.coalesce(clean_str("COMUNA"), clean_str("CIUDAD")).alias("city"),
            clean_str("REGION").alias("state_region"),
        )
        .select("rut_body", "corporate_address", "city", "state_region")
    )


def build(names: pl.DataFrame, activities: pl.DataFrame, addresses: pl.DataFrame) -> pl.DataFrame:
    end = _date_dmy("FECHA_TG_VIG")
    return (
        names.join(activities, on="rut_body", how="left").join(addresses, on="rut_body", how="left")
        .with_columns(
            (pl.col("rut_body").cast(pl.Utf8) + pl.col("DV").str.strip_chars().str.to_uppercase()).alias("tax_id"),
            end.alias("_end"),
        )
        .with_columns(
            pl.col("tax_id").map_elements(format_rut, return_dtype=pl.Utf8).alias("tax_id_formatted"),
            (pl.col("rut_body").map_elements(rut_check_digit, return_dtype=pl.Utf8) == pl.col("DV").str.strip_chars().str.to_uppercase()).alias("tax_id_valid_checksum"),
            clean_str("RAZON_SOCIAL").map_elements(fix_double_utf8, return_dtype=pl.Utf8).alias("legal_name"),
            pl.when(pl.col("_end").is_not_null()).then(pl.lit("INACTIVE")).otherwise(pl.lit("ACTIVE")).alias("status"),
            pl.concat_str([pl.lit("SII "), pl.col("SUBTIPO").fill_null("?"),
                           pl.when(pl.col("_end").is_not_null()).then(pl.lit(" | término vigencia ") + pl.col("FECHA_TG_VIG")).otherwise(pl.lit(" | vigente"))]).alias("status_raw"),
            _date_dmy("FECHA_INICIO_VIG").alias("incorporation_date"),
            pl.when(pl.col("_end").is_not_null())
            .then(pl.concat_str([pl.lit('[{"code": "CL_TERMINO_VIGENCIA", "severity": "MEDIUM", "description": "SII: legal entity validity ended (FECHA_TG_VIG).", "source_date": "'),
                                 pl.col("_end").cast(pl.Utf8), pl.lit('"}]')]))
            .otherwise(pl.lit("[]")).alias("tax_risk_flags"),
        )
        .filter(pl.col("legal_name").is_not_null())
    )


def _as_of(meta: dict) -> date:
    lm = meta.get("last_modified")
    return parsedate_to_datetime(lm).date() if lm else datetime.fromisoformat(meta["fetched_at"]).date()


def run(mode: Mode = "sample", refresh: bool = False) -> ConnectorResult:
    d = raw_dir("CL")
    sources: list[SourceStat] = []
    before = fetch.METER.local_used()
    names_zip = fetch.download(URLS["cl_sii_nombres"], d / "PUB_NOMBRES_PJ.zip", refresh=refresh)
    meta = fetch.read_meta(names_zip)
    with zipfile.ZipFile(names_zip) as z:
        entries = {i.filename: i for i in z.infolist()}
        names_entry = next(n for n in entries if "NOMBRES" in n.upper())
        sub_entry = next(n for n in entries if "SUBTIPO" in n.upper())
        subtypes = pl.read_csv(io.StringIO(z.read(sub_entry).decode("utf-8", errors="replace").replace("\r", "")), separator="\t", infer_schema=False)
        names = _read_tsv(z.read(names_entry), "cl_sii_nombres")
    sources.append(SourceStat("PUB_NOMBRES_PJ.zip", URLS["cl_sii_nombres"], fetch.METER.local_used() - before, names_zip.stat().st_size, names.height, True,
                              f"entries={sorted(entries)}; last_modified={meta.get('last_modified')}"))
    classified = parse_names(names, subtypes, SAMPLE_COMPANIES if mode == "sample" else None)
    max_rut = int(classified["rut_body"].max())

    def past_max(line: bytes) -> bool:
        head = line.split(b"\t", 1)[0]
        return head.isdigit() and int(head) > max_rut

    streamed = {}
    for key, fname in (("cl_sii_actecos", "PUB_NOM_ACTECOS"), ("cl_sii_direcciones", "PUB_NOM_DIRECCIONES")):
        b0 = fetch.METER.local_used()
        if mode == "sample":
            entry = fetch.stream_zip_entry(URLS[key], d / f"{fname}.head.zip", max_compressed=STREAM_CAP, stop=past_max, refresh=refresh)
            lines, complete, name = entry.lines, entry.complete, entry.name
        else:
            z = fetch.download(URLS[key], d / f"{fname}.zip", refresh=refresh)
            with zipfile.ZipFile(z) as zf:
                name = zf.namelist()[0]
                lines, complete = zf.read(name).split(b"\n"), True
        streamed[key] = _read_tsv(lines, key)
        sources.append(SourceStat(f"{fname}.zip", URLS[key], fetch.METER.local_used() - b0, None, streamed[key].height, complete,
                                  f"entry={name}; streamed until RUT>{max_rut:,}" if mode == "sample" else f"entry={name}"))

    acts = pick_activity(streamed["cl_sii_actecos"])
    addrs = pick_address(streamed["cl_sii_direcciones"])
    df = build(classified, acts, addrs)
    as_of = _as_of(meta)
    frame = finalize(df.drop([c for c in df.columns if c.isupper() or c.startswith("_") and c != ACTION_COL]),
                     country="CL", source_name=SOURCE_NAME, source_url=URLS["cl_sii_nombres"], data_as_of=as_of)
    subtype_mix = dict(classified.group_by("cod_subtipo").len().sort("len", descending=True).head(8).iter_rows())
    notes = [
        f"CL names_total={names.height} sample_range_rows={classified.height} max_rut={max_rut:,}",
        f"CL actions={dict(classified[ACTION_COL].value_counts().iter_rows())} subtypes_top={subtype_mix}",
        f"CL with_activity={frame['industry_code'].is_not_null().sum()} with_address={frame['corporate_address'].is_not_null().sum()}",
        f"CL source-side mojibake: repaired={df['RAZON_SOCIAL'].str.contains('[ÃÂ][\\x80-\\xbf]').sum() - df['legal_name'].str.contains('[ÃÂ][\\x80-\\xbf]').sum()}"
        f" irreparable(lost byte '?')={df['legal_name'].str.contains('Ã?', literal=True).sum()}",
    ]
    hashes = {k: contracts.contract_hash(k) for k in URLS}
    return ConnectorResult("CL", frame, classified.height, as_of, hashes, sources, notes)
