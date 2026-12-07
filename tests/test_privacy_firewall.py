"""Adversarial tests — the firewall must leak 0 natural persons and 0 MEI/EI personal contacts.

Uses ONLY `tests/fixtures/synthetic_privacy_cases.json` (clearly marked synthetic) plus property tests.
Connector-level firewall tests over real parsing paths live in the connector test modules.
"""

import json
from pathlib import Path

import polars as pl
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from kyb import privacy as p

CASES = json.loads((Path(__file__).parent / "fixtures" / "synthetic_privacy_cases.json").read_text())


def _frame(country: str, rows: list[dict]) -> pl.DataFrame:
    base = {
        "country": country,
        "tax_id_formatted": "x",
        "tax_id_valid_checksum": True,
        "trade_name": None,
        "status": "ACTIVE",
        "status_raw": "x",
        "city": None,
        "state_region": None,
        "industry_description": None,
        "corporate_address": None,
        "privacy_redacted": False,
    }
    return pl.DataFrame([{**base, **r} for r in rows], infer_schema_length=None)


# ----------------------------------------------------------------------------- classifiers
@pytest.mark.parametrize("case", CASES["br"], ids=lambda c: c["case"])
def test_classify_br(case):
    assert p.classify_br(case["natureza_juridica"], case["opcao_mei"]) == case["expect"]


@pytest.mark.parametrize("case", CASES["cl"], ids=lambda c: c["case"])
def test_classify_cl(case):
    assert p.classify_cl(case["rut_body"], case["cod_subtipo"]) == case["expect"]


@pytest.mark.parametrize("case", CASES["co"], ids=lambda c: c["case"])
def test_classify_co(case):
    assert p.classify_co(case["organizacion_juridica"], case["clase_identificacion"], case["categoria_matricula"]) == case["expect"]


@pytest.mark.parametrize("case", CASES["mx"], ids=lambda c: c["case"])
def test_classify_mx(case):
    assert p.classify_mx(case["rfc"]) == case["expect"]


def test_vectorised_classifiers_match_scalar():
    br = pl.DataFrame(CASES["br"]).with_columns(a=p.br_action_expr())
    assert br["a"].to_list() == br["expect"].to_list()
    cl = pl.DataFrame(CASES["cl"], schema_overrides={"rut_body": pl.Utf8}).with_columns(a=p.cl_action_expr())
    assert cl["a"].to_list() == cl["expect"].to_list()
    co = pl.DataFrame(CASES["co"]).with_columns(a=p.co_action_expr())
    assert co["a"].to_list() == co["expect"].to_list()
    mx = pl.DataFrame(CASES["mx"]).with_columns(a=p.mx_action_expr())
    assert mx["a"].to_list() == mx["expect"].to_list()


# ----------------------------------------------------------------------------- enforce(): end-to-end
def test_br_enforce_zero_leaks():
    rows = [
        {"tax_id": c["cnpj"], "legal_name": c["legal_name"], "corporate_address": c["corporate_address"], "_privacy_action": c["expect"]}
        for c in CASES["br"]
    ]
    out, rep = p.enforce(_frame("BR", rows), "BR")
    assert rep.blocked_natural_person == 2 and rep.redacted_individual == 3
    assert out.height == 5
    redacted = out.filter(pl.col("tax_id").is_in(["11222333000181", "11222333000262", "11222333000343"]))
    assert redacted["corporate_address"].null_count() == 3
    assert redacted["privacy_redacted"].all()
    text = " ".join(str(v) for v in out.select(p.TEXT_COLUMNS[:3]).to_series(0).to_list())
    assert "12345678909" not in text and "123.456.789-09" not in text and "@" not in text
    assert p.CPF_MASK in text and p.EMAIL_MASK in text
    assert "PRODUTOR" not in text and "CANDIDATO" not in text
    # A legit company keeps its corporate address.
    assert out.filter(pl.col("tax_id") == "11222333000777")["corporate_address"].item() == "AV INDUSTRIAL 100"


def test_cl_enforce_blocks_natural_rut_even_if_classifier_said_allow():
    rows = [
        {"tax_id": "123456785", "legal_name": "SYNTH PERSONA", "_privacy_action": "ALLOW"},  # body 12.345.678 < 50M
        {"tax_id": "760785806", "legal_name": "SYNTH LTDA", "_privacy_action": "ALLOW"},
    ]
    out, rep = p.enforce(_frame("CL", rows), "CL")
    assert out["tax_id"].to_list() == ["760785806"]
    assert rep.blocked_natural_person == 1


def test_mx_enforce_blocks_persona_fisica_even_if_classifier_said_allow():
    rows = [
        {"tax_id": "GODE561231GR8", "legal_name": "SYNTH FISICA", "_privacy_action": "ALLOW"},
        {"tax_id": "AAA080808HL8", "legal_name": "SYNTH MORAL SA DE CV", "_privacy_action": "ALLOW"},
    ]
    out, _ = p.enforce(_frame("MX", rows), "MX")
    assert out["tax_id"].to_list() == ["AAA080808HL8"]


def test_enforce_requires_classification():
    with pytest.raises(p.PrivacyViolation):
        p.enforce(_frame("BR", [{"tax_id": "11222333000181", "legal_name": "X"}]), "BR")


def test_assert_clean_rejects_forbidden_co_columns():
    df = _frame("CO", [{"tax_id": "9000018789", "legal_name": "SYNTH SAS", "representante_legal": "SYNTH PERSON"}])
    with pytest.raises(p.PrivacyViolation, match="representante_legal"):
        p.assert_clean(df, "CO")


def test_assert_clean_rejects_cpf_left_in_text():
    df = _frame("BR", [{"tax_id": "11222333000181", "legal_name": "SYNTH 52998224725"}])
    with pytest.raises(p.PrivacyViolation, match="CPF"):
        p.assert_clean(df, "BR")


def test_cpf_rule_is_brazil_only_but_email_rule_is_global():
    # Real CL case: a foreign company's address carries an 11-digit Australian ABN (not a CPF).
    df = _frame("CL", [{"tax_id": "591469509", "legal_name": "SYNTH@MAIL.COM", "corporate_address": "ABN 95010994359 PO BOX 44",
                        "_privacy_action": "ALLOW"}])
    out, rep = p.enforce(df, "CL")
    assert out.height == 0 and rep.pii_scrubbed == 1  # name was only an e-mail -> unusable row dropped
    df2 = _frame("CL", [{"tax_id": "591469509", "legal_name": "SYNTH CORP contacto@synth.example", "corporate_address": "ABN 95010994359 PO BOX 44",
                         "_privacy_action": "ALLOW"}])
    out2, _ = p.enforce(df2, "CL")
    assert out2["corporate_address"].item() == "ABN 95010994359 PO BOX 44"
    assert out2["legal_name"].item() == f"SYNTH CORP {p.EMAIL_MASK}"


@pytest.mark.parametrize(
    "name",
    [  # formats that escaped the first firewall version in REAL RFB data (Checkpoint 1)
        "SYNTH NOME CPF- 562965256-72", "SYNTH CPF 599455597-53", "SYNTH CPF318724926-49", "SYNTH CPF 127 326 136 49",
        "SYNTH CPF 546.789.356.49", "SYNTH CPF: 440415516-68", "SYNTH CPF73946192653", "SYNTH 529.982.247-25 E 52998224725",
        # verifier round-2 adversarial separators
        "SYNTH 529_982_247_25", "SYNTH 529*982*247*25", "SYNTH 529|982|247|25", "SYNTH 529\\982\\247\\25", "SYNTH 529–982–247–25",
        "SYNTH 529\u00a0982\u00a0247\u00a025", "SYNTH 529.982.247\x96 25",
    ],
)
def test_real_world_cpf_formats_are_masked(name):
    out, _ = p.enforce(_frame("BR", [{"tax_id": "11222333000181", "legal_name": name, "_privacy_action": "REDACT"}]), "BR")
    masked = out["legal_name"].item()
    assert not p.contains_valid_cpf(masked) and not any(ch.isdigit() for ch in masked.split("SYNTH", 1)[1].replace("E", ""))


def test_formatted_cnpj_in_name_is_not_mangled():
    out, rep = p.enforce(_frame("BR", [{"tax_id": "11222333000181", "legal_name": "SYNTH HOLDING 12.345.678/0001-90", "_privacy_action": "ALLOW"}]), "BR")
    assert out["legal_name"].item() == "SYNTH HOLDING 12.345.678/0001-90" and rep.pii_scrubbed == 0


@pytest.mark.parametrize(
    ("nat", "mei", "expected"),
    [(" 4120", None, "BLOCK"), ("4120 ", None, "BLOCK"), ("412-0", None, "BLOCK"), (" 2135 ", None, "REDACT"), ("213-5", None, "REDACT"),
     ("2062", " s ", "REDACT"), ("", None, "REDACT"), (None, None, "REDACT"), ("20X2", None, "REDACT"), ("2062", "N", "ALLOW")],
)
def test_br_whitespace_and_format_variants(nat, mei, expected):
    assert p.classify_br(nat, mei) == expected
    df = pl.DataFrame({"natureza_juridica": [nat], "opcao_mei": [mei]}, schema={"natureza_juridica": pl.Utf8, "opcao_mei": pl.Utf8})
    assert df.with_columns(a=p.br_action_expr())["a"].item() == expected


@pytest.mark.parametrize(
    ("org", "clase", "cat"),
    [("PERSONA  NATURAL", "NIT", "X"), ("PERSONA-NATURAL", "NIT", "X"), ("PERSONA_NATURAL", "NIT", "X"), ("PERSONANATURAL", "NIT", "X"), (" persona natural ", "NIT", "X"), ("SAS", " cedula ", "X"), ("SAS", "NIT", "persona  natural"), ("  ", "NIT", "X")],
)
def test_co_whitespace_variants_blocked(org, clase, cat):
    assert p.classify_co(org, clase, cat) == "BLOCK"
    df = pl.DataFrame({"organizacion_juridica": [org], "clase_identificacion": [clase], "categoria_matricula": [cat]})
    assert df.with_columns(a=p.co_action_expr())["a"].item() == "BLOCK"


@pytest.mark.parametrize(("name", "expected"), [("SUCESION SYNTH PEREZ", "BLOCK"), ("SYNTH JULIA SUC", "BLOCK"), ("SUC. SYNTH", "BLOCK"),
                                                ("HEREDEROS SYNTH", "BLOCK"), ("SYNTH M HERENCIA E I R L", "REDACT"), ("SYNTH M HERENCIA LTDA", "ALLOW"),
                                                ("SUCURSAL SYNTH LTDA", "ALLOW"), ("SUCRE SYNTH SPA", "ALLOW")])
def test_cl_estate_name_rule(name, expected):
    assert p.classify_cl(76_000_000, "411", name) == expected
    df = pl.DataFrame({"rut_body": ["76000000"], "cod_subtipo": ["411"], "n": [name]})
    assert df.with_columns(a=p.cl_action_expr(name="n"))["a"].item() == expected


def test_assert_record_clean_on_responses():
    with pytest.raises(p.PrivacyViolation):
        p.assert_record_clean({"country": "CL", "tax_id": "123456785", "legal_name": "X"})
    with pytest.raises(p.PrivacyViolation):
        p.assert_record_clean({"country": "BR", "tax_id": "1", "legal_name": "X a@b.co"})
    p.assert_record_clean({"country": "MX", "tax_id": "AAA080808HL8", "legal_name": "SYNTH SA"})


# ----------------------------------------------------------------------------- property tests
# Separator variants observed in REAL RFB razões sociais (Checkpoint-1 verifier finding).
_cpf = st.from_regex(r"[0-9]{3}[ .\-/:]{0,2}[0-9]{3}[ .\-/:]{0,2}[0-9]{3}[ .\-/:]{0,3}[0-9]{2}", fullmatch=True)
_words = st.text(alphabet=st.characters(whitelist_categories=("Lu",), max_codepoint=0x7F), min_size=1, max_size=20)


@settings(max_examples=300)
@given(_words, _cpf, _words, st.sampled_from(["", " ", "CPF", "CPF- ", "CPF: "]))
def test_any_embedded_cpf_is_scrubbed(prefix, cpf, suffix, glue):
    name = f"{prefix} {glue}{cpf} {suffix}"
    assert cpf not in p.scrub_text(name)
    df = _frame("BR", [{"tax_id": "11222333000181", "legal_name": name, "_privacy_action": "REDACT"}])
    out, _ = p.enforce(df, "BR")
    assert cpf not in out["legal_name"].item()


@settings(max_examples=200)
@given(st.integers(min_value=1, max_value=49_999_999))
def test_no_cl_rut_below_50m_survives(body):
    from kyb.validators import rut_check_digit

    df = _frame("CL", [{"tax_id": f"{body}{rut_check_digit(body)}", "legal_name": "SYNTH", "_privacy_action": "ALLOW"}])
    out, _ = p.enforce(df, "CL")
    assert out.height == 0


def test_contains_valid_cpf_is_independent_of_regex():
    assert p.contains_valid_cpf("X 529 _ 982 * 247 | 25 Y")
    assert not p.contains_valid_cpf("SALAS 901/903/905/907")
    assert not p.contains_valid_cpf("12.345.678/0001-90")
    assert not p.contains_valid_cpf("529982247AB25")  # letters break the run


def test_co_nit_outside_legal_entity_range_is_blocked():
    # Real case: "EMPRESA UNIPERSONAL" whose NIT 307738020 derives from the owner's cédula.
    rows = [{"tax_id": "3077380201", "legal_name": "SYNTH PERSONA EMPRESA UNIPERSONAL", "_privacy_action": "ALLOW"},
            {"tax_id": "9000018789", "legal_name": "SYNTH SAS", "_privacy_action": "ALLOW"}]
    out, rep = p.enforce(_frame("CO", rows), "CO")
    assert out["tax_id"].to_list() == ["9000018789"] and rep.blocked_natural_person == 1


@pytest.mark.parametrize(("nat", "mei", "expected"), [
    ("2305", "N", "REDACT"), ("2313", "N", "REDACT"), ("2321", None, "REDACT"), ("2135", "N", "REDACT"),
    ("2062", "N", "ALLOW"), ("4120", None, "BLOCK"),
])
def test_br_single_owner_naturezas_redacted(nat, mei, expected):
    assert p.classify_br(nat, mei) == expected
    df = pl.DataFrame({"natureza_juridica": [nat], "opcao_mei": [mei]}, schema={"natureza_juridica": pl.Utf8, "opcao_mei": pl.Utf8})
    assert df.with_columns(a=p.br_action_expr())["a"].item() == expected


@pytest.mark.parametrize(("subtipo", "name", "expected"), [
    ("211", "SYNTH UNO EIRL", "REDACT"),
    ("211", "SYNTH DOS E.I.R.L.", "REDACT"),
    ("211", "SYNTH TRES E.I.R.L", "REDACT"),
    ("211", "SYNTH CUATRO E I R L", "REDACT"),
    ("211", "SYNTH CINCO EMPRESA INDIVIDUAL", "REDACT"),
    ("211", "SYNTH SEIS EMPR. INDIVIDUAL", "REDACT"),
    ("999", "SYNTH DIGITAL EIRL.", "REDACT"),
    ("211", "D G BRET E IRL D NTE", "ALLOW"),  # UK & Northern Ireland — must NOT false-positive
    ("211", "SYNTH M HERENCIA LTDA", "ALLOW"),
    ("211", "SUCESION SYNTH EIRL", "BLOCK"),
])
def test_cl_eirl_name_classified_across_subtypes_without_ireland_false_positive(subtipo, name, expected):
    assert p.classify_cl(76_000_000, subtipo, name) == expected
    df = pl.DataFrame({"rut_body": ["76000000"], "cod_subtipo": [subtipo], "n": [name]})
    assert df.with_columns(a=p.cl_action_expr(name="n"))["a"].item() == expected


@pytest.mark.parametrize("name", ["SYNTH 529  - 982  - 247  - 25", "SYNTH 529....982....247....25"])
def test_br_cpf_four_char_separator_scrubbed_without_aborting_batch(name):
    df = _frame("BR", [{"tax_id": "11222333000181", "legal_name": name, "status_raw": "ATIVA · natureza 2135",
                        "corporate_address": "RUA SINTETICA 99", "_privacy_action": "REDACT"}])
    out, rep = p.enforce(df, "BR")
    assert rep.pii_scrubbed == 1
    assert p.CPF_MASK in out["legal_name"].item()
    assert not p.contains_valid_cpf(out["legal_name"].item())


@pytest.mark.parametrize("nat", ["2135", "2305", "2313", "2321"])
def test_br_mei_response_gate_guards_unredacted_and_address(nat):
    unredacted = {
        "country": "BR", "tax_id": "11222333000181", "legal_name": "SYNTH MEI ***.***.***-**",
        "status_raw": f"ATIVA · natureza {nat}", "corporate_address": None, "privacy_redacted": False,
    }
    with pytest.raises(p.PrivacyViolation, match="without redaction"):
        p.assert_record_clean(unredacted)

    with_addr = {**unredacted, "corporate_address": "RUA RESIDENCIAL 42", "privacy_redacted": True}
    with pytest.raises(p.PrivacyViolation, match="address"):
        p.assert_record_clean(with_addr)

    p.assert_record_clean({**with_addr, "corporate_address": None})


def test_co_cedula_nit_blocked_at_response_gate():
    co_natural_nit = {
        "country": "CO", "tax_id": "3077380201", "legal_name": "SYNTH PERSONA EMPRESA UNIPERSONAL",
        "status_raw": "ACTIVA", "corporate_address": None, "privacy_redacted": False,
    }
    with pytest.raises(p.PrivacyViolation):
        p.assert_record_clean(co_natural_nit)


def test_assert_record_clean_full_parity():
    # BR: 4xxx pessoa fisica, non-CNPJ tax_id, gap-5 CPF in text
    with pytest.raises(p.PrivacyViolation, match="4xxx"):
        p.assert_record_clean({"country": "BR", "tax_id": "11222333000181", "legal_name": "SYNTH PF",
                               "status_raw": "ATIVA · natureza 4120", "privacy_redacted": False})
    with pytest.raises(p.PrivacyViolation, match="non-CNPJ"):
        p.assert_record_clean({"country": "BR", "tax_id": "123", "legal_name": "SYNTH", "status_raw": "ATIVA · natureza 2062"})
    with pytest.raises(p.PrivacyViolation, match="PII pattern"):
        p.assert_record_clean({"country": "BR", "tax_id": "11222333000181", "legal_name": "SYNTH 529....982....247....25",
                               "status_raw": "ATIVA · natureza 2062"})

    # CL: single-owner by status_raw or legal_name must be redacted and have no address
    for rec in (
        {"country": "CL", "tax_id": "761112220", "legal_name": "SYNTH UNO", "status_raw": "SII EMPR. INDIVIDUAL RESP. LTDA. | vigente"},
        {"country": "CL", "tax_id": "761112220", "legal_name": "SYNTH DOS", "status_raw": "SII ENTIDAD INDIVIDUAL EDUC. | vigente"},
        {"country": "CL", "tax_id": "761112220", "legal_name": "SYNTH TRES E.I.R.L.", "status_raw": "SII SOC. RESP. LTDA. | vigente"},
    ):
        with pytest.raises(p.PrivacyViolation, match="without redaction"):
            p.assert_record_clean({**rec, "corporate_address": None, "privacy_redacted": False})
        with pytest.raises(p.PrivacyViolation, match="address"):
            p.assert_record_clean({**rec, "corporate_address": "CALLE 1", "privacy_redacted": True})
        p.assert_record_clean({**rec, "corporate_address": None, "privacy_redacted": True})

    # UK & Northern Ireland must NOT trigger CL single-owner check
    p.assert_record_clean({"country": "CL", "tax_id": "590592609", "legal_name": "D G BRET E IRL D NTE",
                           "status_raw": "SII ENTIDAD SIN RESIDENCIA | vigente", "corporate_address": "LONDRES 1", "privacy_redacted": False})


def test_privacy_audit_detects_new_br_and_cl_single_owner_gaps(tmp_path):
    from datetime import date
    from kyb import audit, db
    from kyb.connectors.base import finalize

    con = db.connect(tmp_path / "audit_gap.duckdb")
    br = finalize(pl.DataFrame({
        "tax_id": ["11222333000181"], "tax_id_formatted": ["11.222.333/0001-81"], "tax_id_valid_checksum": [True],
        "legal_name": ["SYNTH EIRELI"], "corporate_address": ["RUA CASA 1"], "status_raw": ["ATIVA · natureza 2305"],
        "privacy_redacted": [False],
    }), country="BR", source_name="SYNTH", source_url="https://example.invalid", data_as_of=date(2026, 1, 1))
    cl = finalize(pl.DataFrame({
        "tax_id": ["761112220"], "tax_id_formatted": ["76.111.222-0"], "tax_id_valid_checksum": [True],
        "legal_name": ["SYNTH COSA E.I.R.L."], "corporate_address": ["CASA 2"],
        "status_raw": ["SII SOC. RESPONSABILIDAD LIMITADA | vigente"], "privacy_redacted": [False],
    }), country="CL", source_name="SYNTH", source_url="https://example.invalid", data_as_of=date(2026, 1, 1))
    db.load_country(con, "BR", br, staging_dir=tmp_path)
    db.load_country(con, "CL", cl, staging_dir=tmp_path)
    res = audit.privacy_audit(con)
    con.close()
    assert res["br_individual_with_address"] == 1
    assert res["br_individual_not_flagged"] == 1
    assert res["cl_single_owner_with_address"] == 1
    assert res["cl_single_owner_not_flagged"] == 1
