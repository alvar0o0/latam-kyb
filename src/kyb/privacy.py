"""Legal firewall — LGPD (Brazil) + Ley 21.719 (Chile) + natural-person exclusion everywhere.

Two layers (defense in depth):

1. Country classifiers (`classify_*`) decide per source row: ALLOW, REDACT (keep the legal entity but
   strip personal contact/address — Brazilian MEI / Empresário Individual) or BLOCK (natural person).
2. `enforce()` is the single gate every canonical DataFrame passes before reaching DuckDB. It drops
   BLOCK rows, redacts REDACT rows, scrubs CPF/e-mail patterns from every text column and re-checks
   the tax id with country-specific legal-entity rules. `assert_clean()` raises if anything slipped.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum

import polars as pl

from kyb.validators import CL_LEGAL_ENTITY_MIN_RUT, CNPJ_RE, RFC_MORAL_RE, is_valid_cpf, normalize_rfc


class Action(StrEnum):
    ALLOW = "ALLOW"
    REDACT = "REDACT"
    BLOCK = "BLOCK"


class PrivacyViolation(RuntimeError):
    """Raised when personal data would reach storage or an API response."""


# ----------------------------------------------------------------------------- PII patterns
# CPF: any 11 digits, optionally separated by up to 5 non-alphanumeric chars between digits, not adjacent to
# other digits. Real RFB names carry e.g. "CPF- 562965256-72", "CPF 127 326 136 49", "CPF73946192653",
# "546.789.356.49". A formatted CNPJ (groups 2-3-3-4-2) can never yield an 11-digit group-aligned window.
_CPF_SEP = r"[^0-9A-Za-z]{0,5}"  # any non-alphanumeric glue: . - _ * | \\ – NBSP ... (matches contains_valid_cpf max_gap=5)
_CPF_CORE = rf"[0-9](?:{_CPF_SEP}[0-9]){{10}}"
CPF_RE = re.compile(rf"(?<![0-9]){_CPF_CORE}(?![0-9])")
EMAIL_PATTERN = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
EMAIL_RE = re.compile(EMAIL_PATTERN)
CPF_MASK = "***.***.***-**"
EMAIL_MASK = "[email-redacted]"
# Polars' regex engine has no look-around: emulate it with captured non-digit boundaries.
_PL_CPF = rf"(^|[^0-9])({_CPF_CORE})([^0-9]|$)"


def scrub_text(text: str | None, *, cpf: bool = True) -> str | None:
    if text is None:
        return None
    if cpf:
        text = CPF_RE.sub(CPF_MASK, text)
    return EMAIL_RE.sub(EMAIL_MASK, text)


def contains_pii(text: str | None, *, cpf: bool = True) -> bool:
    return bool(text) and bool((cpf and CPF_RE.search(text)) or EMAIL_RE.search(text))


def _digit_groups(text: str, max_gap: int = 5) -> list[str]:
    """Regex-free tokenizer: concatenate digit groups separated by <= max_gap non-alphanumeric chars."""
    out, cur, gap = [], [], 0
    groups: list[str] = []
    for ch in text + "\x00A":
        if ch.isdigit() and ch.isascii():
            cur.append(ch)
            gap = 0
            continue
        if cur:
            groups.append("".join(cur))
            cur = []
        if ch.isalnum() or gap >= max_gap:
            if groups:
                out.append(groups)
            groups, gap = [], 0
        else:
            gap += 1
    return [g for g in out if g]  # type: ignore[misc]


def contains_valid_cpf(text: str | None) -> bool:
    """Independent of CPF_RE: any run of consecutive digit groups totalling 11 digits that passes the checksum."""
    for groups in _digit_groups(text or ""):
        for i in range(len(groups)):
            acc = ""
            for g in groups[i:]:
                acc += g
                if len(acc) == 11 and is_valid_cpf(acc):
                    return True
                if len(acc) >= 11:
                    break
    return False


def _scrub_cpf_expr(e: pl.Expr) -> pl.Expr:
    rep = "${1}" + CPF_MASK.replace("*", "*") + "${3}"
    # twice: a boundary char consumed by one match can hide an immediately adjacent second CPF
    return e.str.replace_all(_PL_CPF, rep).str.replace_all(_PL_CPF, rep)


def _norm_expr(col: str) -> pl.Expr:
    """Upper-case, trimmed, inner whitespace collapsed — classifiers must not be fooled by spacing."""
    return pl.col(col).cast(pl.Utf8).fill_null("").str.replace_all(r"\s+", " ").str.strip_chars().str.to_uppercase()


def _norm(v: object) -> str:
    return re.sub(r"\s+", " ", str(v if v is not None else "")).strip().upper()


# ----------------------------------------------------------------------------- BR
BR_INDIVIDUAL_ENTREPRENEUR = "2135"  # Empresário (Individual) — includes every MEI
# Single-owner BR legal forms whose address/contact frequently points to a natural person's home (LGPD):
# 2135 = Empresário Individual/MEI, 2305 = EIRELI Empresária, 2313 = EIRELI Simples, 2321 = Soc. Unipessoal de Advocacia.
BR_SINGLE_OWNER_NATUREZAS = frozenset({"2135", "2305", "2313", "2321"})
BR_SINGLE_OWNER_STATUS_RE = re.compile(r"natureza (?:2135|2305|2313|2321)\b")
BR_PESSOA_FISICA_STATUS_RE = re.compile(r"natureza 4\d{3}\b")


def classify_br(natureza_juridica: str | None, opcao_mei: str | None = None) -> Action:
    nat = re.sub(r"\D", "", str(natureza_juridica or ""))
    if nat.startswith("4"):  # 4xxx = "Pessoas Físicas" (produtor rural PF, candidato, ...)
        return Action.BLOCK
    if nat in BR_SINGLE_OWNER_NATUREZAS or _norm(opcao_mei) == "S" or len(nat) != 4:
        return Action.REDACT  # unknown/garbled natureza: cannot prove it is not an individual -> redact
    return Action.ALLOW


def br_action_expr(natureza: str = "natureza_juridica", mei: str = "opcao_mei") -> pl.Expr:
    nat = pl.col(natureza).cast(pl.Utf8).fill_null("").str.replace_all(r"[^0-9]", "")
    is_mei = _norm_expr(mei) == "S"
    return (
        pl.when(nat.str.starts_with("4"))
        .then(pl.lit(Action.BLOCK.value))
        .when(nat.is_in(list(BR_SINGLE_OWNER_NATUREZAS)) | is_mei | (nat.str.len_chars() != 4))
        .then(pl.lit(Action.REDACT.value))
        .otherwise(pl.lit(Action.ALLOW.value))
    )


# ----------------------------------------------------------------------------- CL
CL_NON_LEGAL_PERSON_SUBTYPES = frozenset({"311", "312", "313", "314", "315"})  # "SIN PER. JURIDICA"
# Single-owner entities whose registered domicile is frequently the owner's home (Ley 21.719, conservative):
# 212 = EMPR. INDIVIDUAL RESP. LTDA. (EIRL), 820 = ENTIDAD INDIVIDUAL EDUCACIONAL.
CL_SINGLE_OWNER_SUBTYPES = frozenset({"212", "820"})
# EIRL / Empresa Individual entities can also appear under other SII subtypes; avoid matching "E IRL D" (UK & N. Ireland).
CL_SINGLE_OWNER_NAME_RE = r"(^|[^A-Z])(EIRL\.?|E(?:\.\s*|\s+)I(?:\.\s*|\s+)R(?:\.\s*|\s+)L\.?|EMPR(?:ESA|\.)\s+INDIVIDUAL)([^A-Z]|$)"
# Estates of deceased natural persons filed under other subtypes (seen in real data under 411/517):
# "SUCESION DIEGO ...", "... JULIA SUC". Conservative name rule (Ley 21.719).
CL_ESTATE_NAME_RE = r"(^|[^A-Z])(SUCESION|SUCESIÓN|SUC\.?|HEREDEROS)([^A-Z]|$)"  # not HERENCIA: common surname


def classify_cl(rut_body: int | str | None, cod_subtipo: str | None = None, legal_name: str | None = None) -> Action:
    try:
        body = int(re.sub(r"\D", "", str(rut_body)))
    except ValueError:
        return Action.BLOCK
    sub = re.sub(r"\D", "", str(cod_subtipo or ""))
    if body < CL_LEGAL_ENTITY_MIN_RUT or sub in CL_NON_LEGAL_PERSON_SUBTYPES:
        return Action.BLOCK
    if re.search(CL_ESTATE_NAME_RE, _norm(legal_name)):
        return Action.BLOCK
    if sub in CL_SINGLE_OWNER_SUBTYPES or re.search(CL_SINGLE_OWNER_NAME_RE, _norm(legal_name)):
        return Action.REDACT
    return Action.ALLOW


def cl_action_expr(rut: str = "rut_body", subtipo: str = "cod_subtipo", name: str | None = None) -> pl.Expr:
    body = pl.col(rut).cast(pl.Utf8).str.replace_all(r"[^0-9]", "").cast(pl.Int64, strict=False)
    sub = pl.col(subtipo).cast(pl.Utf8).fill_null("").str.replace_all(r"[^0-9]", "")
    blocked = body.is_null() | (body < CL_LEGAL_ENTITY_MIN_RUT) | sub.is_in(list(CL_NON_LEGAL_PERSON_SUBTYPES))
    redacted = sub.is_in(list(CL_SINGLE_OWNER_SUBTYPES))
    if name is not None:
        norm_name = _norm_expr(name)
        blocked = blocked | norm_name.str.contains(CL_ESTATE_NAME_RE)
        redacted = redacted | norm_name.str.contains(CL_SINGLE_OWNER_NAME_RE)
    return (
        pl.when(blocked)
        .then(pl.lit(Action.BLOCK.value))
        .when(redacted)
        .then(pl.lit(Action.REDACT.value))
        .otherwise(pl.lit(Action.ALLOW.value))
    )


# ----------------------------------------------------------------------------- CO
CO_NATURAL = "PERSONA NATURAL"
CO_LEGAL_ENTITY_NIT_RE = r"^[89][0-9]{8}[0-9]$"


def classify_co(organizacion_juridica: str | None, clase_identificacion: str | None, categoria_matricula: str | None) -> Action:
    letters = lambda v: re.sub(r"[^A-Z]", "", _norm(v))  # noqa: E731 — "PERSONA-NATURAL", "PERSONA_NATURAL"...
    org, cat, clase = letters(organizacion_juridica), letters(categoria_matricula), letters(clase_identificacion)
    if not org or "PERSONANATURAL" in org or "PERSONANATURAL" in cat or clase != "NIT":
        return Action.BLOCK
    return Action.ALLOW


def co_action_expr() -> pl.Expr:
    org, cat, clase = (_norm_expr(c).str.replace_all("[^A-Z]", "") for c in ("organizacion_juridica", "categoria_matricula", "clase_identificacion"))
    blocked = (org == "") | org.str.contains("PERSONANATURAL", literal=True) | cat.str.contains("PERSONANATURAL", literal=True) | (clase != "NIT")
    return pl.when(blocked).then(pl.lit(Action.BLOCK.value)).otherwise(pl.lit(Action.ALLOW.value))


# Columns that describe natural persons in RUES and must never be requested nor stored.
CO_FORBIDDEN_COLUMNS = frozenset(
    {
        "primer_apellido",
        "segundo_apellido",
        "primer_nombre",
        "segundo_nombre",
        "representante_legal",
        "num_identificacion_representante_legal",
        "clase_identificacion_rl",
    }
)


# ----------------------------------------------------------------------------- MX
def classify_mx(rfc: str | None) -> Action:
    """SAT 69-B mixes personas físicas (13-char RFC) and morales (12-char). Keep morales only."""
    return Action.ALLOW if RFC_MORAL_RE.fullmatch(normalize_rfc(rfc)) else Action.BLOCK


def mx_action_expr(rfc: str = "rfc") -> pl.Expr:
    ok = _norm_expr(rfc).str.replace_all(r"[^0-9A-ZÑ&]", "").str.contains(RFC_MORAL_RE.pattern)
    return pl.when(ok).then(pl.lit(Action.ALLOW.value)).otherwise(pl.lit(Action.BLOCK.value))


# ----------------------------------------------------------------------------- final gate
TEXT_COLUMNS = ("legal_name", "trade_name", "corporate_address", "city", "state_region", "industry_description", "status_raw")
REDACTED_COLUMNS = ("corporate_address",)  # personal address/contact of MEI/EI
ACTION_COL = "_privacy_action"


@dataclass
class FirewallReport:
    country: str
    rows_in: int = 0
    blocked_natural_person: int = 0
    redacted_individual: int = 0
    pii_scrubbed: int = 0
    rows_out: int = 0
    notes: list[str] = field(default_factory=list)


def _pii_regex(country: str) -> str:
    """CPF is a Brazilian identifier: scrubbing 11-digit runs elsewhere would mangle e.g. foreign ABNs."""
    return f"{_PL_CPF}|{EMAIL_PATTERN}" if country == "BR" else EMAIL_PATTERN


def _legal_entity_tax_id_expr(country: str) -> pl.Expr:
    tid = pl.col("tax_id")
    if country == "CL":
        return tid.str.slice(0, tid.str.len_chars() - 1).cast(pl.Int64, strict=False) >= CL_LEGAL_ENTITY_MIN_RUT
    if country == "MX":
        return tid.str.contains(RFC_MORAL_RE.pattern)
    if country == "BR":
        return tid.str.contains(CNPJ_RE.pattern)
    if country == "CO":  # DIAN legal-entity NITs: 9-digit body in the 8xx/9xx ranges (+ DV); others derive from a cédula
        return tid.str.contains(CO_LEGAL_ENTITY_NIT_RE)
    raise ValueError(country)


def enforce(df: pl.DataFrame, country: str) -> tuple[pl.DataFrame, FirewallReport]:
    """Apply the firewall to a canonical-column DataFrame carrying a `_privacy_action` column."""
    if ACTION_COL not in df.columns:
        raise PrivacyViolation(f"{country}: DataFrame reached the firewall without `{ACTION_COL}` classification")
    rep = FirewallReport(country=country, rows_in=df.height)
    df = df.with_columns([pl.col(c).cast(pl.Utf8) for c in TEXT_COLUMNS + ("tax_id",) if c in df.columns])

    blocked = (df[ACTION_COL] == Action.BLOCK.value) | ~df.select(_legal_entity_tax_id_expr(country).fill_null(False)).to_series()
    rep.blocked_natural_person = int(blocked.sum())
    df = df.filter(~blocked)

    is_redact = pl.col(ACTION_COL) == Action.REDACT.value
    rep.redacted_individual = int(df.select(is_redact.sum()).item())
    df = df.with_columns(
        [pl.when(is_redact).then(pl.lit(None, dtype=pl.Utf8)).otherwise(pl.col(c)).alias(c) for c in REDACTED_COLUMNS]
        + [(pl.col("privacy_redacted").fill_null(False) | is_redact).alias("privacy_redacted")]
    )

    text_cols = [c for c in TEXT_COLUMNS if c in df.columns]
    pii_any = pl.any_horizontal([pl.col(c).fill_null("").str.contains(_pii_regex(country)) for c in text_cols])
    rep.pii_scrubbed = int(df.select(pii_any.sum()).item())
    if rep.pii_scrubbed:
        df = df.with_columns(
            [
                (_scrub_cpf_expr(pl.col(c)) if country == "BR" else pl.col(c)).str.replace_all(EMAIL_PATTERN, EMAIL_MASK)
                for c in text_cols
            ]
            + [(pl.col("privacy_redacted") | pii_any).alias("privacy_redacted")]
        )
    unusable = pl.col("legal_name").fill_null("").str.replace_all(r"[\s*.\-]|" + re.escape(EMAIL_MASK), "") == ""
    dropped = int(df.select(unusable.sum()).item())
    if dropped:  # e.g. a real SII entity whose only registered name was an e-mail address
        rep.notes.append(f"dropped {dropped} rows whose legal_name was only personal data")
        df = df.filter(~unusable)
    df = df.drop(ACTION_COL)
    rep.rows_out = df.height
    assert_clean(df, country)
    return df, rep


def assert_clean(df: pl.DataFrame, country: str) -> None:
    """Hard post-condition: no natural-person ids, no CPF/e-mail anywhere, no forbidden columns."""
    leaked_cols = CO_FORBIDDEN_COLUMNS.intersection(df.columns)
    if leaked_cols:
        raise PrivacyViolation(f"{country}: forbidden personal columns present: {sorted(leaked_cols)}")
    if df.height == 0:
        return
    bad_ids = df.filter(~_legal_entity_tax_id_expr(country).fill_null(False)).height
    if bad_ids:
        raise PrivacyViolation(f"{country}: {bad_ids} rows with non-legal-entity tax ids")
    for c in (c for c in TEXT_COLUMNS if c in df.columns):
        hits = df.filter(pl.col(c).fill_null("").str.contains(_pii_regex(country))).height
        if hits:
            raise PrivacyViolation(f"{country}: {hits} rows with CPF/e-mail pattern in `{c}`")
        if country == "BR":  # independent scalar check with the CPF checksum
            leaked = [v for v in df[c].drop_nulls().to_list() if contains_valid_cpf(v)]
            if leaked:
                raise PrivacyViolation(f"BR: {len(leaked)} values with a checksum-valid CPF in `{c}`")


def assert_record_clean(record: dict) -> None:
    """Scalar gate used on API/MCP/Apify responses (belt and braces)."""
    country, tid = record.get("country"), str(record.get("tax_id", ""))
    for c in TEXT_COLUMNS:
        text = record.get(c) or ""
        if EMAIL_RE.search(text) or (country == "BR" and (CPF_RE.search(text) or contains_valid_cpf(text))):
            raise PrivacyViolation(f"PII pattern in response field `{c}`")
    status_raw = str(record.get("status_raw") or "")
    if country == "CL":
        if not tid[:-1].isdigit() or int(tid[:-1]) < CL_LEGAL_ENTITY_MIN_RUT:
            raise PrivacyViolation("CL natural-person RUT in response")
        if status_raw.startswith(("SII EMPR. INDIVIDUAL", "SII ENTIDAD INDIVIDUAL")) or re.search(
            CL_SINGLE_OWNER_NAME_RE, _norm(record.get("legal_name"))
        ):
            if record.get("corporate_address"):
                raise PrivacyViolation("CL single-owner address in response")
            if not record.get("privacy_redacted"):
                raise PrivacyViolation("CL single-owner served without redaction")
    elif country == "MX":
        if not RFC_MORAL_RE.fullmatch(tid):
            raise PrivacyViolation("MX persona física RFC in response")
    elif country == "CO":
        if not re.fullmatch(CO_LEGAL_ENTITY_NIT_RE, tid):
            raise PrivacyViolation("CO non-legal-entity NIT in response")
    elif country == "BR":
        if not CNPJ_RE.fullmatch(tid):
            raise PrivacyViolation("BR non-CNPJ tax_id in response")
        if BR_PESSOA_FISICA_STATUS_RE.search(status_raw):
            raise PrivacyViolation("BR pessoa física (natureza 4xxx) in response")
        if BR_SINGLE_OWNER_STATUS_RE.search(status_raw):
            if record.get("corporate_address"):
                raise PrivacyViolation("BR individual entrepreneur address in response")
            if not record.get("privacy_redacted"):
                raise PrivacyViolation("BR individual entrepreneur served without redaction")
