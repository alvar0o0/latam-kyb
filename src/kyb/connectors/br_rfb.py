"""BR — Receita Federal "Dados Abertos CNPJ" (public Nextcloud share, WebDAV).

--sample (bounded, ≈30 MB of network):
  * list monthly folders via WebDAV PROPFIND and pick the latest one;
  * download the small lookup tables (Cnaes, Municipios, Naturezas, Motivos);
  * stream the first MBs of `Empresas{shard}.zip` (sorted by cnpj_basico -> max key K),
    stream `Estabelecimentos{shard}.zip` keeping head offices (matriz) with cnpj_basico <= K,
    stream `Simples.zip` (sorted) until cnpj_basico > K to get the MEI flag.
--full: downloads every shard (≈7 GB compressed) — VPS only.

Personal data never mapped: phones, fax, e-mail columns are dropped at parse time; `Socios*.zip`
(partners' CPFs) is never downloaded. MEI / Empresário Individual (2135) get address redacted;
naturezas 4xxx (Pessoa Física) are blocked by the firewall.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import date
from xml.etree import ElementTree

import httpx
import polars as pl

from kyb import contracts, fetch
from kyb.connectors.base import ConnectorResult, Mode, SourceStat, clean_str, finalize, raw_dir
from kyb.privacy import ACTION_COL, br_action_expr
from kyb.validators import format_cnpj, is_valid_cnpj

BASE = "https://arquivos.receitafederal.gov.br/public.php/dav/files/gn672Ad4CF8N6TK/Dados/Cadastros/CNPJ/"
SHARE_URL = "https://arquivos.receitafederal.gov.br/index.php/s/gn672Ad4CF8N6TK?dir=/Dados/Cadastros/CNPJ"
SOURCE_NAME = "Receita Federal do Brasil — Dados Abertos CNPJ"
SAMPLE_SHARD = 1
EMPRESAS_BYTES = 5 * 1024 * 1024
ESTAB_BYTES = 20 * 1024 * 1024
SIMPLES_CAP = 10 * 1024 * 1024
LOOKUPS = ("Cnaes", "Municipios", "Naturezas", "Motivos")
CONTACT_COLUMNS = ("ddd_1", "telefone_1", "ddd_2", "telefone_2", "ddd_fax", "fax", "correio_eletronico")

SITUACAO = {  # code -> (status, flag code, severity, description)
    "01": ("DISSOLVED", "BR_NULA", "HIGH", "Receita Federal: CNPJ declared NULL (nulidade)."),
    "02": ("ACTIVE", None, None, None),
    "03": ("SUSPENDED", "BR_SUSPENSA", "MEDIUM", "Receita Federal: CNPJ suspended."),
    "04": ("SUSPENDED", "BR_INAPTA", "HIGH", "Receita Federal: CNPJ INAPTA (tax filings omitted / irregular)."),
    "08": ("DISSOLVED", "BR_BAIXADA", "MEDIUM", "Receita Federal: CNPJ BAIXADA (closed)."),
}


def list_months() -> list[str]:
    def attempt() -> str:
        with fetch.client() as c:
            r = c.request("PROPFIND", BASE, headers={"Depth": "1"})
            r.raise_for_status()
            return r.text

    xml = fetch.with_retries(attempt, what="PROPFIND RFB")
    fetch.METER.add(BASE, len(xml))  # type: ignore[arg-type]
    hrefs = [e.text or "" for e in ElementTree.fromstring(xml).iter("{DAV:}href")]  # type: ignore[arg-type]
    return sorted({m.group(1) for h in hrefs if (m := re.search(r"/(\d{4}-\d{2})/$", h))})


def as_of_from_entry(entry_name: str) -> date | None:
    """RFB entry names embed the extraction date, e.g. `K3241.K03200Y1.D61114.EMPRECSV` -> 2026-11-14."""
    m = re.search(r"\.D(\d)(\d{2})(\d{2})\.", entry_name)
    if not m:
        return None
    try:
        return date(2020 + int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def read_rfb_csv(blob: bytes | list[bytes], source: str) -> pl.DataFrame:
    """Headerless, `;`-separated, latin-1, every field quoted."""
    data = blob if isinstance(blob, bytes) else b"\n".join(blob)
    cols = contracts.get_contract(source)["columns"]
    text = data.decode("latin-1")
    first = text.split("\n", 1)[0]
    observed = len(next(csv.reader([first], delimiter=";")))
    df = pl.read_csv(io.StringIO(text), has_header=False, separator=";", quote_char='"', infer_schema=False,
                     new_columns=cols, truncate_ragged_lines=True)
    widths = {len(r) for r in csv.reader(text.splitlines()[:: max(1, text.count("\n") // 2000)], delimiter=";")}
    if len(widths) > 1:  # ragged rows anywhere in a spread sample = positional drift
        raise contracts.SchemaDriftError(contracts.DriftDiff(source=source, column_count=(len(cols), max(widths))))
    contracts.validate(source, [f"c{i}" for i in range(observed)], contracts.spread_sample(df.iter_rows(named=True), df.height))
    contracts.check_encoding(source, data)  # whole blob: Empresas has ~1 non-ASCII byte in its first 2 MB
    return df


def _lookup(month: str, table: str, refresh: bool) -> tuple[pl.DataFrame, SourceStat]:
    b0 = fetch.METER.local_used()
    url = f"{BASE}{month}/{table}.zip"
    path = fetch.download(url, raw_dir("BR") / month / f"{table}.zip", refresh=refresh)
    with zipfile.ZipFile(path) as z:
        df = read_rfb_csv(z.read(z.namelist()[0]), "br_rfb_lookup")
    return df, SourceStat(f"{table}.zip", url, fetch.METER.local_used() - b0, path.stat().st_size, df.height)


def parse(empresas: pl.DataFrame, estab: pl.DataFrame, simples: pl.DataFrame, lk: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """Join RFB tables into a classified canonical-ish frame (pure; contact columns never selected)."""
    estab = estab.drop([c for c in CONTACT_COLUMNS if c in estab.columns])
    matriz = estab.filter(pl.col("identificador_matriz_filial") == "1")
    df = (
        empresas.select("cnpj_basico", "razao_social", "natureza_juridica")
        .join(matriz, on="cnpj_basico", how="inner")
        .join(simples.select("cnpj_basico", "opcao_mei"), on="cnpj_basico", how="left")
        .join(lk["Naturezas"].rename({"codigo": "natureza_juridica", "descricao": "natureza_desc"}), on="natureza_juridica", how="left")
        .join(lk["Cnaes"].rename({"codigo": "cnae_fiscal_principal", "descricao": "industry_description"}), on="cnae_fiscal_principal", how="left")
        .join(lk["Municipios"].rename({"codigo": "municipio", "descricao": "city"}), on="municipio", how="left")
        .join(lk["Motivos"].rename({"codigo": "motivo_situacao_cadastral", "descricao": "motivo_desc"}), on="motivo_situacao_cadastral", how="left")
        .with_columns(br_action_expr("natureza_juridica", "opcao_mei").alias(ACTION_COL))
    )
    tax_id = pl.concat_str("cnpj_basico", "cnpj_ordem", "cnpj_dv")
    sit = pl.col("situacao_cadastral").str.strip_chars()
    status = sit.replace_strict({k: v[0] for k, v in SITUACAO.items()}, default="UNKNOWN")
    street = pl.concat_str([clean_str(c) for c in ("tipo_logradouro", "logradouro", "numero", "complemento")], separator=" ", ignore_nulls=True)
    address = pl.concat_str([street, clean_str("bairro"), pl.concat_str([pl.lit("CEP "), clean_str("cep")])], separator=", ", ignore_nulls=True)
    sit_date = pl.col("data_situacao_cadastral").str.to_date("%Y%m%d", strict=False).cast(pl.Utf8)

    flag_json = pl.lit("")
    for code, (_st, fcode, sev, desc) in SITUACAO.items():
        if fcode:
            one = pl.concat_str([pl.lit(f'{{"code": "{fcode}", "severity": "{sev}", "description": "{desc} Motivo: '),
                                 pl.col("motivo_desc").fill_null("n/d").str.replace_all('"', "'"), pl.lit('", "source_date": '),
                                 pl.when(sit_date.is_null()).then(pl.lit("null")).otherwise(pl.lit('"') + sit_date + pl.lit('"')), pl.lit("}")])
            flag_json = pl.when(sit == code).then(one).otherwise(flag_json)
    especial = clean_str("situacao_especial")
    esp_json = pl.concat_str([pl.lit('{"code": "BR_SITUACAO_ESPECIAL", "severity": "HIGH", "description": "Receita Federal situação especial: '),
                              especial.str.replace_all('"', "'"), pl.lit('", "source_date": null}')])
    flags = pl.concat_str([flag_json, pl.when(especial.is_not_null()).then(esp_json).otherwise(pl.lit(""))], separator="")
    flags = pl.lit("[") + flags.str.replace(r"\}\{", "}, {") + pl.lit("]")

    return df.select(
        tax_id.alias("tax_id"),
        tax_id.map_elements(format_cnpj, return_dtype=pl.Utf8).alias("tax_id_formatted"),
        tax_id.map_elements(is_valid_cnpj, return_dtype=pl.Boolean).alias("tax_id_valid_checksum"),
        clean_str("razao_social").alias("legal_name"),
        clean_str("nome_fantasia").alias("trade_name"),
        status.alias("status"),
        pl.concat_str([pl.lit("RFB situação "), sit, pl.lit(" | natureza "), pl.col("natureza_juridica"), pl.lit(" "),
                       pl.col("natureza_desc").fill_null("?")]).alias("status_raw"),
        pl.col("data_inicio_atividade").str.to_date("%Y%m%d", strict=False).alias("incorporation_date"),
        clean_str("cnae_fiscal_principal").alias("industry_code"),
        clean_str("industry_description").alias("industry_description"),
        clean_str("city").alias("city"),
        clean_str("uf").alias("state_region"),
        address.alias("corporate_address"),
        flags.alias("tax_risk_flags"),
        pl.col(ACTION_COL),
    ).filter(pl.col("legal_name").is_not_null())


def run(mode: Mode = "sample", refresh: bool = False, month: str | None = None, shard: int = SAMPLE_SHARD) -> ConnectorResult:
    month = month or list_months()[-1]
    d = raw_dir("BR") / month
    sources: list[SourceStat] = []
    lk: dict[str, pl.DataFrame] = {}
    for table in LOOKUPS:
        try:
            lk[table], st = _lookup(month, table, refresh)
            sources.append(st)
        except (httpx.HTTPError, ValueError) as exc:  # Motivos timed out once during exploration
            if table != "Motivos":
                raise
            lk[table] = pl.DataFrame({"codigo": [], "descricao": []}, schema={"codigo": pl.Utf8, "descricao": pl.Utf8})
            sources.append(SourceStat(f"{table}.zip", f"{BASE}{month}/{table}.zip", 0, None, 0, False, f"FAILED: {exc!r}"))

    if mode == "full":
        return run_full(month, lk, sources, refresh)

    b0 = fetch.METER.local_used()
    emp = fetch.stream_zip_entry(f"{BASE}{month}/Empresas{shard}.zip", d / f"Empresas{shard}.head.zip", max_compressed=EMPRESAS_BYTES, refresh=refresh)
    empresas = read_rfb_csv(emp.lines, "br_rfb_empresas")
    max_key = empresas["cnpj_basico"].max()
    sources.append(SourceStat(f"Empresas{shard}.zip", f"{BASE}{month}/Empresas{shard}.zip", fetch.METER.local_used() - b0, None, empresas.height, emp.complete,
                              f"entry={emp.name}; first {EMPRESAS_BYTES >> 20} MB; cnpj_basico <= {max_key}"))

    b0 = fetch.METER.local_used()
    est = fetch.stream_zip_entry(f"{BASE}{month}/Estabelecimentos{shard}.zip", d / f"Estabelecimentos{shard}.head.zip", max_compressed=ESTAB_BYTES, refresh=refresh)
    estab = read_rfb_csv(est.lines, "br_rfb_estabelecimentos").filter(pl.col("cnpj_basico") <= max_key)
    sources.append(SourceStat(f"Estabelecimentos{shard}.zip", f"{BASE}{month}/Estabelecimentos{shard}.zip", fetch.METER.local_used() - b0, None,
                              len(est.lines), est.complete, f"entry={est.name}; first {ESTAB_BYTES >> 20} MB; rows with basico<=K: {estab.height}"))

    b0 = fetch.METER.local_used()
    key_bytes = max_key.encode()

    def past_key(line: bytes) -> bool:
        return line[1:9] > key_bytes

    sim = fetch.stream_zip_entry(f"{BASE}{month}/Simples.zip", d / "Simples.head.zip", max_compressed=SIMPLES_CAP, stop=past_key, refresh=refresh)
    simples = read_rfb_csv(sim.lines, "br_rfb_simples")
    sources.append(SourceStat("Simples.zip", f"{BASE}{month}/Simples.zip", fetch.METER.local_used() - b0, None, simples.height, sim.complete,
                              f"entry={sim.name}; streamed until cnpj_basico > {max_key}"))

    df = parse(empresas, estab, simples, lk)
    as_of = as_of_from_entry(emp.name) or date.fromisoformat(f"{month}-01")
    frame = finalize(df, country="BR", source_name=SOURCE_NAME, source_url=SHARE_URL, data_as_of=as_of)
    nat = dict(df[ACTION_COL].value_counts().iter_rows())
    hashes = {k: contracts.contract_hash(k) for k in ("br_rfb_empresas", "br_rfb_estabelecimentos", "br_rfb_simples", "br_rfb_lookup")}
    notes = [f"BR month={month} shard={shard} empresas={empresas.height} estab_rows={len(est.lines)} matriz_joined={df.height}",
             f"BR actions={nat} mei_in_simples={int((simples['opcao_mei'] == 'S').sum())}"]
    return ConnectorResult("BR", frame, empresas.height, as_of, hashes, sources, notes)


# ----------------------------------------------------------------------------- --full (VPS)
FULL_SHARDS = range(10)


def _transcode_entry(zip_path, out_path) -> str:
    """Stream the single CSV inside an RFB ZIP to a UTF-8 file (polars' lazy reader needs UTF-8)."""
    with zipfile.ZipFile(zip_path) as z:
        name = z.namelist()[0]
        with z.open(name) as src, open(out_path, "w", encoding="utf-8", newline="") as dst:
            reader = io.TextIOWrapper(src, encoding="latin-1", newline="")
            while chunk := reader.read(8 << 20):
                dst.write(chunk)
    return name


def _scan(path, source: str) -> pl.LazyFrame:
    cols = contracts.get_contract(source)["columns"]
    with open(path, encoding="utf-8") as fh:
        head = [next(fh, "") for _ in range(2000)]
    sample = pl.read_csv(io.StringIO("".join(head)), has_header=False, separator=";", infer_schema=False, new_columns=cols)
    contracts.validate(source, [f"c{i}" for i in range(len(next(csv.reader([head[0]], delimiter=";"))))], sample.iter_rows(named=True))
    return pl.scan_csv(path, has_header=False, separator=";", quote_char='"', infer_schema=False, new_columns=cols, truncate_ragged_lines=True)


def run_full(month: str, lk: dict[str, pl.DataFrame], sources: list[SourceStat], refresh: bool = False) -> ConnectorResult:
    """Every shard (≈7 GB compressed, ≈60M establishments). Needs ≥ 40 GB disk; meant for a VPS cron."""
    d = raw_dir("BR") / month / "full"
    d.mkdir(parents=True, exist_ok=True)

    def get(name: str) -> tuple[str, object]:
        b0 = fetch.METER.local_used()
        zp = fetch.download(f"{BASE}{month}/{name}.zip", d / f"{name}.zip", refresh=refresh)
        csv_path = d / f"{name}.utf8.csv"
        entry = _transcode_entry(zp, csv_path)
        sources.append(SourceStat(f"{name}.zip", f"{BASE}{month}/{name}.zip", fetch.METER.local_used() - b0, zp.stat().st_size, 0, True, f"entry={entry}"))
        return entry, csv_path

    _, simples_csv = get("Simples")
    simples = _scan(simples_csv, "br_rfb_simples").select("cnpj_basico", "opcao_mei").collect()
    frames, entry, rows_read = [], "", 0
    for shard in FULL_SHARDS:
        entry, emp_csv = get(f"Empresas{shard}")
        _, est_csv = get(f"Estabelecimentos{shard}")
        empresas = _scan(emp_csv, "br_rfb_empresas").select("cnpj_basico", "razao_social", "natureza_juridica").collect()
        estab = _scan(est_csv, "br_rfb_estabelecimentos").filter(pl.col("identificador_matriz_filial") == "1").collect()
        rows_read += empresas.height
        frames.append(parse(empresas, estab, simples, lk))
    df = pl.concat(frames, how="vertical_relaxed")
    as_of = as_of_from_entry(entry) or date.fromisoformat(f"{month}-01")
    frame = finalize(df, country="BR", source_name=SOURCE_NAME, source_url=SHARE_URL, data_as_of=as_of)
    hashes = {k: contracts.contract_hash(k) for k in ("br_rfb_empresas", "br_rfb_estabelecimentos", "br_rfb_simples", "br_rfb_lookup")}
    return ConnectorResult("BR", frame, rows_read, as_of, hashes, sources, [f"BR FULL month={month} shards={list(FULL_SHARDS)} rows={frame.height}"])
