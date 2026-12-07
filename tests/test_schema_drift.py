"""Schema-drift detector — simulates government column changes against the real contracts."""

import pytest

from kyb import contracts as c

SII_COLS = ["RUT", "DV", "COD_SUBTIPO", "RAZON_SOCIAL", "FECHA_INICIO_VIG", "FECHA_TG_VIG"]


def test_every_contract_is_well_formed():
    data = c.load_contracts()
    assert {"mx_sat_69b", "co_rues", "cl_sii_nombres", "br_rfb_empresas", "br_rfb_estabelecimentos"} <= set(data["sources"])
    for name, spec in data["sources"].items():
        assert spec["mode"] in {"exact", "superset", "positional"}, name
        assert spec["columns"] and spec["country"] in {"BR", "CO", "MX", "CL"}, name
        assert set(spec.get("probes", {})) <= set(spec["columns"]), name


def test_exact_contract_passes_and_returns_stable_hash():
    h1 = c.validate("cl_sii_nombres", SII_COLS, [{"RUT": "50009350", "DV": "1", "COD_SUBTIPO": "211", "FECHA_INICIO_VIG": "01-01-1993"}])
    assert h1 == c.contract_hash("cl_sii_nombres") and len(h1) == 16


def test_whitespace_and_bom_in_header_are_tolerated():
    cols = ["﻿RUT", " DV", "COD_SUBTIPO", "RAZON_SOCIAL", "FECHA_INICIO_VIG", "FECHA_TG_VIG\r"]
    assert c.diff_columns("cl_sii_nombres", cols).ok


def test_renamed_column_is_detected_with_structured_diff():
    cols = ["RUT", "DV", "COD_SUBTIPO", "NOMBRE_RAZON_SOCIAL", "FECHA_INICIO_VIG", "FECHA_TG_VIG"]
    with pytest.raises(c.SchemaDriftError) as exc:
        c.validate("cl_sii_nombres", cols)
    assert exc.value.diff.missing == ["RAZON_SOCIAL"]
    assert exc.value.diff.unexpected == ["NOMBRE_RAZON_SOCIAL"]
    assert "NOMBRE_RAZON_SOCIAL" in str(exc.value)


def test_reordered_columns_detected():
    with pytest.raises(c.SchemaDriftError) as exc:
        c.validate("cl_sii_nombres", SII_COLS[::-1])
    assert exc.value.diff.reordered


def test_mx_multiline_header_newlines_normalised():
    cols = list(c.get_contract("mx_sat_69b")["columns"])
    cols[4] = "Número y fecha de oficio global\nde presunción SAT"
    assert c.diff_columns("mx_sat_69b", cols).ok


def test_superset_tolerates_new_socrata_columns_but_not_missing():
    cols = list(c.get_contract("co_rues")["columns"]) + ["ciiu5_nueva"]
    assert c.diff_columns("co_rues", cols).ok
    with pytest.raises(c.SchemaDriftError) as exc:
        c.validate("co_rues", [x for x in cols if x != "nit"])
    assert exc.value.diff.missing == ["nit"]


def test_positional_column_count_drift():
    cols = c.get_contract("br_rfb_empresas")["columns"]
    with pytest.raises(c.SchemaDriftError) as exc:
        c.validate("br_rfb_empresas", cols + ["nova_coluna"])
    assert exc.value.diff.column_count == (7, 8)


def test_type_probe_detects_value_drift():
    cols = c.get_contract("br_rfb_empresas")["columns"]
    good = [{"cnpj_basico": f"{i:08d}", "natureza_juridica": "2062"} for i in range(100)]
    c.validate("br_rfb_empresas", cols, good)
    # RFB switching to formatted CNPJ base ("00.000.000") must fail
    bad = [{"cnpj_basico": f"00.000.{i:03d}", "natureza_juridica": "206-2"} for i in range(100)]
    with pytest.raises(c.SchemaDriftError) as exc:
        c.validate("br_rfb_empresas", cols, bad)
    assert set(exc.value.diff.failed_probes) == {"cnpj_basico", "natureza_juridica"}


def test_probe_tolerates_small_dirt_ratio():
    rows = [{"RUT": "50009350", "DV": "1", "COD_SUBTIPO": "211", "FECHA_INICIO_VIG": "01-01-1993"}] * 99
    rows.append({"RUT": "garbage", "DV": "1", "COD_SUBTIPO": "211", "FECHA_INICIO_VIG": "01-01-1993"})
    c.validate("cl_sii_nombres", SII_COLS, rows)  # 99% >= 98%


def test_unknown_source():
    with pytest.raises(KeyError):
        c.get_contract("ar_afip")


def test_probes_see_drift_after_row_2000():
    from kyb.contracts import spread_sample

    cols = c.get_contract("br_rfb_empresas")["columns"]
    rows = [{"cnpj_basico": f"{i:08d}", "natureza_juridica": "2062"} for i in range(3000)]
    rows += [{"cnpj_basico": f"00.{i:06d}", "natureza_juridica": "2062"} for i in range(7000)]  # drift starts mid-file
    with pytest.raises(c.SchemaDriftError):
        c.validate("br_rfb_empresas", cols, spread_sample(rows, len(rows)))


def test_encoding_switch_detected_both_ways():
    text = "AÇÃO ÍNDIO COMPAÑIA " * 50
    c.check_encoding("br_rfb_empresas", text.encode("latin-1"))  # declared latin-1: fine
    with pytest.raises(c.SchemaDriftError, match="encoding"):
        c.check_encoding("br_rfb_empresas", text.encode("utf-8"))  # RFB silently switching to UTF-8
    c.check_encoding("cl_sii_nombres", text.encode("utf-8"))  # SII is UTF-8 (verified on the real file)
    with pytest.raises(c.SchemaDriftError, match="encoding"):
        c.check_encoding("cl_sii_nombres", text.encode("latin-1"))
