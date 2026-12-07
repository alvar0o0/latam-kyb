"""Deterministic, offline tax-id validators for BR (CNPJ), CL (RUT), CO (NIT) and MX (RFC moral).

Every validator exposes the same small API:
    normalize_<id>(raw) -> str            # strip punctuation/whitespace, upper-case
    is_valid_<id>(raw) -> bool            # checksum / structural validation
    format_<id>(raw) -> str               # canonical human format
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

_NON_ALNUM = re.compile(r"[^0-9A-ZÑ&]")


def _clean(raw: str | int | None) -> str:
    return _NON_ALNUM.sub("", str(raw or "").strip().upper())


# --------------------------------------------------------------------------- BR — CNPJ (numeric + alphanumeric 2026)
_CNPJ_W1 = (5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
_CNPJ_W2 = (6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
CNPJ_RE = re.compile(r"^[0-9A-Z]{12}\d{2}$")  # RFB alphanumeric CNPJ (IN RFB 2.229/2024, from July 2026)


def normalize_cnpj(raw: str | int | None) -> str:
    c = re.sub(r"[^0-9A-Z]", "", str(raw or "").upper())
    return c.zfill(14) if c.isdigit() and 0 < len(c) <= 14 else c


def cnpj_check_digits(first12: str) -> str:
    """Mod-11 over char values (ord - 48): identical to the classic algorithm for digits, valid for letters."""

    def dv(body: str, weights: tuple[int, ...]) -> str:
        rest = sum((ord(ch) - 48) * w for ch, w in zip(body, weights)) % 11
        return "0" if rest < 2 else str(11 - rest)

    d1 = dv(first12, _CNPJ_W1)
    return d1 + dv(first12 + d1, _CNPJ_W2)


def is_valid_cnpj(raw: str | int | None) -> bool:
    cnpj = normalize_cnpj(raw)
    if not CNPJ_RE.fullmatch(cnpj) or len(set(cnpj)) == 1:
        return False
    return cnpj[12:] == cnpj_check_digits(cnpj[:12])


def format_cnpj(raw: str | int | None) -> str:
    c = normalize_cnpj(raw)
    if len(c) != 14:
        return c
    return f"{c[:2]}.{c[2:5]}.{c[5:8]}/{c[8:12]}-{c[12:]}"


# --------------------------------------------------------------------------- BR — CPF (natural person id; detection only)
def is_valid_cpf(raw: str | None) -> bool:
    d = re.sub(r"\D", "", str(raw or ""))
    if len(d) != 11 or len(set(d)) == 1:
        return False
    for n in (9, 10):
        s = sum(int(x) * w for x, w in zip(d[:n], range(n + 1, 1, -1)))
        if d[n] != str((s * 10) % 11 % 10):
            return False
    return True


# --------------------------------------------------------------------------- CL — RUT
CL_LEGAL_ENTITY_MIN_RUT = 50_000_000


def normalize_rut(raw: str | int | None) -> str:
    return re.sub(r"[^0-9K]", "", str(raw or "").strip().upper()).lstrip("0")


def rut_check_digit(body: str | int) -> str:
    total, factor = 0, 2
    for d in reversed(str(body)):
        total += int(d) * factor
        factor = 2 if factor == 7 else factor + 1
    rest = 11 - total % 11
    return {11: "0", 10: "K"}.get(rest, str(rest))


def is_valid_rut(raw: str | int | None) -> bool:
    rut = normalize_rut(raw)
    if len(rut) < 2 or not rut[:-1].isdigit():
        return False
    return rut_check_digit(rut[:-1]) == rut[-1]


def is_cl_legal_entity_rut(raw: str | int | None) -> bool:
    """SII convention: legal-entity RUT bodies are >= 50.000.000; lower bodies are natural persons."""
    rut = normalize_rut(raw)
    return is_valid_rut(rut) and int(rut[:-1]) >= CL_LEGAL_ENTITY_MIN_RUT


def format_rut(raw: str | int | None) -> str:
    rut = normalize_rut(raw)
    if len(rut) < 2:
        return rut
    body, dv = rut[:-1], rut[-1]
    return f"{int(body):,}".replace(",", ".") + f"-{dv}" if body.isdigit() else rut


# --------------------------------------------------------------------------- CO — NIT (DIAN)
_NIT_PRIMES = (3, 7, 13, 17, 19, 23, 29, 37, 41, 43, 47, 53, 59, 67, 71)
CO_CLEAN_INPUT_RE = re.compile(r"^[0-9.\-\s]+$")


def normalize_nit(raw: str | int | None) -> str:
    return re.sub(r"\D", "", str(raw or "")).lstrip("0")


def nit_check_digit(body: str | int) -> str:
    digits = str(body)
    if not digits.isdigit() or len(digits) > len(_NIT_PRIMES):
        raise ValueError(f"NIT body must be 1..15 digits, got {body!r}")
    total = sum(int(d) * p for d, p in zip(reversed(digits), _NIT_PRIMES))
    rest = total % 11
    return str(rest if rest in (0, 1) else 11 - rest)


def is_valid_nit(raw: str | int | None) -> bool:
    """`raw` must include the check digit as its last digit (e.g. `900123456-7` or `9001234567`)."""
    nit = normalize_nit(raw)
    if len(nit) < 2 or len(nit) > 16:
        return False
    return nit_check_digit(nit[:-1]) == nit[-1]


def format_nit(raw: str | int | None) -> str:
    nit = normalize_nit(raw)
    return f"{nit[:-1]}-{nit[-1]}" if len(nit) >= 2 else nit


# --------------------------------------------------------------------------- MX — RFC Persona Moral
RFC_MORAL_RE = re.compile(r"^[A-ZÑ&]{3}\d{6}[A-Z0-9]{3}$")
RFC_FISICA_RE = re.compile(r"^[A-ZÑ&]{4}\d{6}[A-Z0-9]{3}$")


def normalize_rfc(raw: str | None) -> str:
    return _clean(raw)


def rfc_date(rfc: str) -> date | None:
    """Incorporation date encoded in a persona-moral RFC (YYMMDD). Pivot: YY > current YY -> 1900s."""
    m = re.match(r"^[A-ZÑ&]{3}(\d{2})(\d{2})(\d{2})", rfc)
    if not m:
        return None
    yy, mm, dd = (int(x) for x in m.groups())
    century = 1900 if yy > date.today().year % 100 else 2000
    try:
        return date(century + yy, mm, dd)
    except ValueError:
        return None


_RFC_DV_TABLE = "0123456789ABCDEFGHIJKLMN&OPQRSTUVWXYZ Ñ"


def rfc_check_digit(rfc: str) -> str:
    """SAT homoclave check digit (mod 11). Morales (12 chars) are left-padded with a space.

    Empirically matches 99.74% of the 12-char RFCs in the real SAT 69-B list.
    """
    body = (" " + rfc[:11]) if len(rfc) == 12 else rfc[:12]
    total = sum(_RFC_DV_TABLE.index(ch) * (13 - i) for i, ch in enumerate(body))
    dv = (11 - total % 11) % 11
    return "A" if dv == 10 else str(dv)


def is_valid_rfc_moral(raw: str | None, *, check_digit: bool = False) -> bool:
    """Structure (official regex) + valid YYMMDD; optionally also the homoclave check digit."""
    rfc = normalize_rfc(raw)
    if not (RFC_MORAL_RE.fullmatch(rfc) and rfc_date(rfc) is not None):
        return False
    return not check_digit or rfc_check_digit(rfc) == rfc[-1]


def is_rfc_fisica(raw: str | None) -> bool:
    return bool(RFC_FISICA_RE.fullmatch(normalize_rfc(raw)))


def format_rfc(raw: str | None) -> str:
    return normalize_rfc(raw)


# --------------------------------------------------------------------------- dispatch
@dataclass(frozen=True)
class TaxIdCheck:
    country: str
    tax_id: str
    tax_id_formatted: str
    structurally_valid: bool
    checksum_valid: bool


def check_tax_id(country: str, raw: str) -> TaxIdCheck:
    """Normalize + validate any supported tax id. `structurally_valid` drives HTTP 400s."""
    country = country.upper()
    if country == "BR":
        n = normalize_cnpj(raw)
        ok = bool(CNPJ_RE.fullmatch(n))
        return TaxIdCheck(country, n, format_cnpj(n), ok, ok and is_valid_cnpj(n))
    if country == "CL":
        n = normalize_rut(raw)
        clean_input = re.fullmatch(r"[0-9.\-\sKk]+", str(raw or "").strip()) is not None  # "12.345.678-X" must not become 1234567-8
        ok = clean_input and 2 <= len(n) <= 9 and n[:-1].isdigit() and (n[-1].isdigit() or n[-1] == "K")
        return TaxIdCheck(country, n, format_rut(n), ok, ok and is_valid_rut(n))
    if country == "CO":
        n = normalize_nit(raw)
        clean_input = CO_CLEAN_INPUT_RE.fullmatch(str(raw or "").strip()) is not None
        ok = clean_input and 2 <= len(n) <= 16
        return TaxIdCheck(country, n, format_nit(n), ok, ok and is_valid_nit(n))
    if country == "MX":
        n = normalize_rfc(raw)
        ok = bool(RFC_MORAL_RE.fullmatch(n) and rfc_date(n) is not None)
        return TaxIdCheck(country, n, format_rfc(n), ok, ok and is_valid_rfc_moral(n, check_digit=True))
    raise ValueError(f"Unsupported country {country!r}")
