"""Post-load audits over the DuckDB file: privacy invariants + Zero-LLM runtime guarantee."""

from __future__ import annotations

import re
from pathlib import Path

import duckdb

from kyb.privacy import contains_valid_cpf, EMAIL_PATTERN

SRC_DIR = Path(__file__).resolve().parent
FORBIDDEN_RUNTIME = re.compile(
    r"^\s*(import|from)\s+(openai|anthropic|langchain\w*|llama_index|google\.generativeai|google\.genai|cohere|mistralai|ollama|transformers|litellm)\b",
    re.MULTILINE,
)
FORBIDDEN_ENV = re.compile(r"(OPENAI|ANTHROPIC|GEMINI|COHERE|MISTRAL)_API_KEY")


_CL_SINGLE_OWNER_SQL = (
    "(status_raw LIKE 'SII EMPR. INDIVIDUAL%' OR status_raw LIKE 'SII ENTIDAD INDIVIDUAL%' "
    r"OR regexp_matches(upper(coalesce(legal_name,'')), '(^|[^A-Z])(EIRL\.?|E(\.\s*|\s+)I(\.\s*|\s+)R(\.\s*|\s+)L\.?|EMPR(ESA|\.)\s+INDIVIDUAL)([^A-Z]|$)'))"
)


def privacy_audit(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Each count MUST be 0. Runs on the real loaded data (doctor + tests + verifier)."""
    q = lambda sql: int(con.execute(sql).fetchone()[0])  # type: ignore[index]  # noqa: E731
    checks = {
        "cl_rut_below_50M": q("SELECT count(*) FROM companies WHERE country='CL' AND TRY_CAST(left(tax_id, length(tax_id)-1) AS BIGINT) < 50000000"),
        "mx_rfc_not_moral": q("SELECT count(*) FROM companies WHERE country='MX' AND NOT regexp_full_match(tax_id, '[A-ZÑ&]{3}[0-9]{6}[A-Z0-9]{3}')"),
        "br_individual_with_address": q("SELECT count(*) FROM companies WHERE country='BR' AND regexp_matches(status_raw, 'natureza (2135|2305|2313|2321)') AND corporate_address IS NOT NULL"),
        "br_individual_not_flagged": q("SELECT count(*) FROM companies WHERE country='BR' AND regexp_matches(status_raw, 'natureza (2135|2305|2313|2321)') AND NOT privacy_redacted"),
        "br_pessoa_fisica_natureza_4xxx": q("SELECT count(*) FROM companies WHERE country='BR' AND regexp_matches(status_raw, 'natureza 4[0-9]{3}')"),
        "cl_single_owner_with_address": q(f"SELECT count(*) FROM companies WHERE country='CL' AND {_CL_SINGLE_OWNER_SQL} AND corporate_address IS NOT NULL"),
        "cl_single_owner_not_flagged": q(f"SELECT count(*) FROM companies WHERE country='CL' AND {_CL_SINGLE_OWNER_SQL} AND NOT privacy_redacted"),
        "emails_in_text": q(f"SELECT count(*) FROM companies WHERE regexp_matches(coalesce(legal_name,'') || ' ' || coalesce(trade_name,'') || ' ' || coalesce(corporate_address,''), '{EMAIL_PATTERN}')"),
    }
    br_text = con.execute("SELECT legal_name, trade_name, corporate_address FROM companies WHERE country='BR'").fetchall()
    checks["br_checksum_valid_cpf_in_text"] = sum(1 for row in br_text for v in row if v and contains_valid_cpf(v))
    return checks


def zero_llm_audit(src_dir: Path = SRC_DIR) -> list[str]:
    """Return offending `file:line` entries (must be empty): no LLM SDK imports or AI API keys in runtime code."""
    hits = []
    for path in sorted(src_dir.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for rx in (FORBIDDEN_RUNTIME, FORBIDDEN_ENV):
            for m in rx.finditer(text):
                if path.name == "audit.py":
                    continue
                hits.append(f"{path.relative_to(src_dir.parent)}:{text[: m.start()].count(chr(10)) + 1}: {m.group(0).strip()}")
    return hits


def privacy_selftest() -> list[str]:
    """Run the live firewall on a tiny SYNTHETIC adversarial frame; returns failures (must be empty)."""
    import polars as pl

    from kyb.privacy import enforce

    base = {"tax_id_formatted": "x", "tax_id_valid_checksum": True, "trade_name": None, "status": "ACTIVE", "status_raw": "",
            "city": None, "state_region": None, "industry_description": None, "privacy_redacted": False}
    cases = {
        "BR": [("11222333000181", "SYNTH MEI CPF- 562965256-72", "RUA X 1", "REDACT"), ("11222333000262", "SYNTH PF", "RUA Y", "BLOCK"),
               ("11222333000343", "SYNTH LTDA", "RUA Z", "ALLOW")],
        "CL": [("123456785", "SYNTH PERSONA", "CALLE 1", "ALLOW"), ("761112220", "SYNTH EIRL", "CASA 2", "REDACT")],
        "MX": [("GODE561231GR8", "SYNTH FISICA", None, "ALLOW")],
    }
    failures = []
    for country, rows in cases.items():
        df = pl.DataFrame([{**base, "country": country, "tax_id": t, "legal_name": n, "corporate_address": a, "_privacy_action": act}
                           for t, n, a, act in rows], infer_schema_length=None)
        out, _ = enforce(df, country)
        blob = out.write_json()
        if country == "BR" and ("56296525672" in blob.replace(".", "").replace("-", "").replace(" ", "") or "SYNTH PF" in blob or "RUA X" in blob):
            failures.append("BR firewall leaked CPF / pessoa física / MEI address")
        if country == "CL" and ("123456785" in blob or "CASA 2" in blob):
            failures.append("CL firewall leaked natural RUT / EIRL address")
        if country == "MX" and out.height:
            failures.append("MX firewall leaked persona física RFC")
    return failures
