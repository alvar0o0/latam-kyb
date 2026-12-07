"""Validators — real tax ids observed in the official datasets + property-based tests (hypothesis)."""

from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from kyb import validators as v
from kyb.models import RiskScore, Severity, TaxRiskFlag, compute_risk_score

# ----------------------------------------------------------------------------- BR CNPJ
# Real CNPJs: Banco do Brasil (Empresas*.zip row "00000000") and Petrobras.
@pytest.mark.parametrize("raw", ["00.000.000/0001-91", "00000000000191", "33.000.167/0001-01", 191])
def test_cnpj_real_valid(raw):
    assert v.is_valid_cnpj(raw)


@pytest.mark.parametrize("raw", ["00.000.000/0001-92", "11111111111111", "123", "", None, "00000000000000"])
def test_cnpj_invalid(raw):
    assert not v.is_valid_cnpj(raw)


def test_cnpj_format():
    assert v.format_cnpj("191") == "00.000.000/0001-91"


@given(st.text(alphabet="0123456789", min_size=12, max_size=12))
def test_cnpj_roundtrip_and_dv_flip(body):
    cnpj = body + v.cnpj_check_digits(body)
    if len(set(cnpj)) == 1:
        return
    assert v.is_valid_cnpj(cnpj)
    bad = cnpj[:-1] + str((int(cnpj[-1]) + 1) % 10)
    assert not v.is_valid_cnpj(bad)


def test_cnpj_alphanumeric_2026():
    # Example published by Receita Federal for the alphanumeric CNPJ: 12.ABC.345/01DE-35
    assert v.is_valid_cnpj("12.ABC.345/01DE-35")
    assert v.normalize_cnpj("12.abc.345/01de-35") == "12ABC34501DE35"
    assert not v.is_valid_cnpj("12.ABC.345/01DE-36")
    assert v.check_tax_id("BR", "12ABC34501DE35").checksum_valid


@pytest.mark.parametrize(("raw", "ok"), [("529.982.247-25", True), ("52998224725", True), ("529 982 247 25", True),
                                         ("52998224724", False), ("11111111111", False), ("123", False)])
def test_cpf_detection(raw, ok):
    assert v.is_valid_cpf(raw) is ok


# ----------------------------------------------------------------------------- CL RUT
# Real legal-entity RUTs read from SII PUB_NOMBRES_PJ.txt + SII's own RUT.
@pytest.mark.parametrize("raw", ["50.009.350-1", "50014790-3", "76078580-6", "60.803.000-K", "60803000k"])
def test_rut_real_valid(raw):
    assert v.is_valid_rut(raw)
    assert v.is_cl_legal_entity_rut(raw)


def test_rut_natural_person_is_not_legal_entity():
    body = 12_345_678
    rut = f"{body}{v.rut_check_digit(body)}"
    assert v.is_valid_rut(rut)
    assert not v.is_cl_legal_entity_rut(rut)


@pytest.mark.parametrize("raw", ["50.009.350-2", "K", "", "ABC", None])
def test_rut_invalid(raw):
    assert not v.is_valid_rut(raw)


def test_rut_format():
    assert v.format_rut("60803000k") == "60.803.000-K"


@given(st.integers(min_value=1_000_000, max_value=99_999_999), st.integers(0, 7), st.integers(1, 9))
def test_rut_detects_any_single_digit_substitution(body, pos, delta):
    s = str(body)
    pos = pos % len(s)
    mutated = s[:pos] + str((int(s[pos]) + delta) % 10) + s[pos + 1 :]
    assert v.is_valid_rut(s + v.rut_check_digit(s))
    assert not v.is_valid_rut(mutated + v.rut_check_digit(s))


# ----------------------------------------------------------------------------- CO NIT
# Real NITs from RUES (c82u-588k, nit + digito_verificacion) and DIAN itself.
@pytest.mark.parametrize("raw", ["900001878-9", "890001456-9", "800.197.268-4", "8001972684"])
def test_nit_real_valid(raw):
    assert v.is_valid_nit(raw)


@pytest.mark.parametrize("raw", ["900001878-8", "1", "", None, "1234567890123456789"])
def test_nit_invalid(raw):
    assert not v.is_valid_nit(raw)


def test_nit_format():
    assert v.format_nit("8001972684") == "800197268-4"


@given(st.integers(min_value=1, max_value=999_999_999_999_999))
def test_nit_roundtrip_and_dv_flip(body):
    dv = v.nit_check_digit(body)
    assert v.is_valid_nit(f"{body}{dv}")
    assert not v.is_valid_nit(f"{body}{(int(dv) + 1) % 10}")


# ----------------------------------------------------------------------------- MX RFC moral
@pytest.mark.parametrize("raw", ["AAA080808HL8", "CAN200622GC2", "aaa-080808-hl8", "Ñ&A991231AB1"])
def test_rfc_moral_valid(raw):
    assert v.is_valid_rfc_moral(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "AAAA080808HL8",  # 13 chars -> persona física
        "AAA081308HL8",  # month 13
        "AAA080230HL8",  # Feb 30
        "AA1080808HL8",
        "",
        None,
    ],
)
def test_rfc_moral_invalid(raw):
    assert not v.is_valid_rfc_moral(raw)


def test_rfc_fisica_detection():
    assert v.is_rfc_fisica("GODE561231GR8")
    assert not v.is_rfc_fisica("AAA080808HL8")


@pytest.mark.parametrize("rfc", ["AAA080808HL8", "CAN200622GC2"])
def test_rfc_check_digit_on_real_sat_rfcs(rfc):
    assert v.rfc_check_digit(rfc) == rfc[-1]
    assert v.is_valid_rfc_moral(rfc, check_digit=True)


def test_rfc_check_digit_mismatch():
    assert v.is_valid_rfc_moral("AAA080808HL9")  # structure ok
    assert not v.is_valid_rfc_moral("AAA080808HL9", check_digit=True)


def test_rfc_date_century_pivot():
    assert v.rfc_date("AAA991231AB1") == date(1999, 12, 31)
    assert v.rfc_date("AAA080808HL8") == date(2008, 8, 8)


# ----------------------------------------------------------------------------- dispatch + score
def test_check_tax_id_dispatch():
    c = v.check_tax_id("br", "00.000.000/0001-91")
    assert (c.tax_id, c.tax_id_formatted, c.checksum_valid) == ("00000000000191", "00.000.000/0001-91", True)
    assert not v.check_tax_id("MX", "GODE561231GR8").structurally_valid
    assert v.check_tax_id("CL", "60.803.000-K").tax_id == "60803000K"
    with pytest.raises(ValueError):
        v.check_tax_id("AR", "1")


def test_risk_score_worst_flag_wins():
    hi = TaxRiskFlag(code="MX_SAT_69B_DEFINITIVO", severity=Severity.HIGH, description="x")
    lo = TaxRiskFlag(code="MX_SAT_69B_DESVIRTUADO", severity=Severity.LOW, description="x")
    assert compute_risk_score([]) == RiskScore.LOW
    assert compute_risk_score([lo]) == RiskScore.LOW
    assert compute_risk_score([lo, hi]) == RiskScore.HIGH


def test_mx_impossible_calendar_date_rejected_as_structurally_invalid():
    impossible_rfc = "SYN990231AB3"  # 31 de febrero de 1999
    assert v.is_valid_rfc_moral(impossible_rfc) is False
    chk = v.check_tax_id("MX", impossible_rfc)
    assert chk.structurally_valid is False


def test_co_nit_with_trailing_letter_rejected_like_cl_clean_input():
    from kyb.service import KybService

    for bad in ("800197268-X", "800197268X", "ABC800197268DEF"):
        assert v.check_tax_id("CO", bad).structurally_valid is False
        _tid, _fmt, ok, _chk = KybService.normalize("CO", bad)
        assert ok is False
