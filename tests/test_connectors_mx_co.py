"""Connectors MX (SAT 69-B) and CO (RUES).

* `synthetic_*` fixtures (clearly marked) reproduce the REAL layouts observed in the official files.
* `real_data` tests run against the cached official downloads in data/raw/ (skipped if absent —
  run `./control-app ingest --sample` first). They never hit the network.
"""

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from kyb.connectors import co_rues, mx_sat69b
from kyb.connectors.base import finalize, row_to_record
from kyb.contracts import SchemaDriftError
from kyb.fetch import RAW_DIR
from kyb.privacy import enforce

FIX = Path(__file__).parent / "fixtures"
MX_REAL = RAW_DIR / "MX" / "Listado_Completo_69-B.csv"
CO_REAL = RAW_DIR / "CO" / "rues_sample.json"
real_mx = pytest.mark.skipif(not MX_REAL.exists(), reason="real SAT file not downloaded yet")
real_co = pytest.mark.skipif(not CO_REAL.exists(), reason="real RUES sample not downloaded yet")


def _pipeline(df, country):
    f = finalize(df, country=country, source_name="test", source_url="test://", data_as_of=date(2025, 12, 31))
    out, rep = enforce(f, country)
    return out, rep


# ----------------------------------------------------------------------------- MX
def test_mx_parse_synthetic_layout():
    df, st = mx_sat69b.parse((FIX / "synthetic_mx_69b.csv").read_bytes())
    assert st["encoding"] == "cp1252" and st["header_row_index"] == 2
    assert st["data_as_of"] == date(2025, 12, 31)
    assert st["rows"] == 5 and st["rfc_listed_multiple_times"] == 1
    out, rep = _pipeline(df, "MX")
    assert rep.blocked_natural_person == 1  # 13-char RFC
    assert set(out["tax_id"]) == {"SYN080808AB3", "SYN991231XY1", "SYN100303L50"}
    uno = out.filter(pl.col("tax_id") == "SYN080808AB3").row(0, named=True)
    codes = [f["code"] for f in json.loads(uno["tax_risk_flags"])]
    assert codes == ["MX_SAT_69B_DEFINITIVO", "MX_SAT_69B_SENTENCIA_FAVORABLE"]
    assert uno["risk_score"] == "HIGH" and uno["incorporation_date"] == date(2008, 8, 8)
    assert out.filter(pl.col("tax_id") == "SYN991231XY1")["risk_score"].item() == "MEDIUM"
    assert out.filter(pl.col("tax_id") == "SYN100303L50")["risk_score"].item() == "LOW"
    for r in out.iter_rows(named=True):
        row_to_record(r)


def test_mx_header_missing_is_drift_not_crash():
    raw = (FIX / "synthetic_mx_69b.csv").read_bytes().replace(b"\r\nNo,RFC", b"\r\nNum,RFC")
    with pytest.raises(SchemaDriftError):
        mx_sat69b.parse(raw)


def test_mx_header_drift_is_rejected():
    raw = (FIX / "synthetic_mx_69b.csv").read_bytes().replace("Nombre del Contribuyente".encode("cp1252"), b"Razon Social")
    with pytest.raises(SchemaDriftError):
        mx_sat69b.parse(raw)


@real_mx
def test_mx_real_full_file():
    raw = MX_REAL.read_bytes()
    assert len(raw) > 4_000_000  # full official CSV, not a sample
    df, st = mx_sat69b.parse(raw)
    out, rep = _pipeline(df, "MX")
    assert st["rows"] > 10_000 and rep.blocked_natural_person > 1_000
    assert out["tax_id"].str.len_chars().eq(12).all()
    assert out["tax_id_valid_checksum"].mean() > 0.97  # homoclave DV holds for ~99% of real RFCs
    assert {"HIGH", "MEDIUM", "LOW"} <= set(out["risk_score"])
    assert not st["unknown_situations"]


# ----------------------------------------------------------------------------- CO
SYN_CO = [  # SYNTHETIC rows mimicking real RUES JSON shapes
    {"razon_social": "SINTETICA UNO SAS", "nit": "900001878", "digito_verificacion": "9", "organizacion_juridica": "SOCIEDADES POR ACCIONES SIMPLIFICADAS SAS",
     "clase_identificacion": "NIT", "categoria_matricula": "SOCIEDAD ó PERSONA JURIDICA PRINCIPAL ó ESAL", "estado_matricula": "ACTIVA",
     "fecha_matricula": "20150101", "ultimo_ano_renovado": "2022", "cod_ciiu_act_econ_pri": "6201", "camara_comercio": "BOGOTA",
     "representante_legal": "PERSONA SINTETICA", "num_identificacion_representante_legal": "12345678"},
    {"razon_social": "SINTETICA UNO SAS", "nit": "900001878", "digito_verificacion": "9", "organizacion_juridica": "SOCIEDADES POR ACCIONES SIMPLIFICADAS SAS",
     "clase_identificacion": "NIT", "categoria_matricula": "SOCIEDAD ó PERSONA JURIDICA PRINCIPAL ó ESAL",
     "estado_matricula": "MATRÍCULA CANCELADA POR TRASLADO DE DOMICILIO", "fecha_matricula": "20100101", "camara_comercio": "CALI"},
    {"razon_social": "PERSONA NATURAL SINTETICA", "nit": "12345678", "digito_verificacion": "1", "organizacion_juridica": "PERSONA NATURAL",
     "clase_identificacion": "CEDULA DE CIUDADANIA", "categoria_matricula": "PERSONA NATURAL", "estado_matricula": "ACTIVA"},
    {"razon_social": "SINTETICA DOS LTDA", "nit": "890001456", "digito_verificacion": "8", "organizacion_juridica": "SOCIEDAD LIMITADA",
     "clase_identificacion": "NIT", "categoria_matricula": "SOCIEDAD ó PERSONA JURIDICA PRINCIPAL ó ESAL", "estado_matricula": "CANCELADA",
     "fecha_cancelacion": "20051229", "cod_ciiu_act_econ_pri": "9999"},
]


def test_co_parse_synthetic():
    df = co_rues.parse(SYN_CO, date(2026, 11, 6))
    assert not {"representante_legal", "num_identificacion_representante_legal"} & set(df.columns)
    out, rep = _pipeline(df, "CO")
    assert rep.blocked_natural_person == 1
    assert out.height == 2
    uno = out.filter(pl.col("tax_id") == "9000018789").row(0, named=True)
    assert uno["status"] == "ACTIVE" and uno["city"] == "BOGOTA"  # active registration wins the dedupe
    assert [f["code"] for f in json.loads(uno["tax_risk_flags"])] == ["CO_RENOVACION_VENCIDA"]
    dos = out.filter(pl.col("tax_id") == "8900014568").row(0, named=True)
    assert dos["tax_id_valid_checksum"] is False and dos["status"] == "DISSOLVED" and dos["industry_code"] is None
    assert {f["code"] for f in json.loads(dos["tax_risk_flags"])} == {"CO_MATRICULA_CANCELADA", "CO_NIT_DV_INVALIDO"}
    assert dos["risk_score"] == "MEDIUM"
    blob = out.write_json()
    assert "PERSONA SINTETICA" not in blob and "12345678" not in blob.replace("9000018789", "")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("ACTIVA", "ACTIVE"), ("CANCELADA", "DISSOLVED"), ("MATRÍCULA NUEVA, CONSTITUCIÓN POR TRASLADO", "ACTIVE"),
     ("MATRÍCULA CANCELADA POR TRASLADO DE DOMICILIO", "INACTIVE"), ("MATRÍCULA CANCELADA LEY 1429", "DISSOLVED"),
     ("MATRÍCULA CANCELADA POR FUSIÓN", "DISSOLVED"), ("SIN ESTADO", "UNKNOWN"), (None, "UNKNOWN")],
)
def test_co_status_map(raw, expected):
    assert co_rues.map_status(raw) == expected


@real_co
def test_co_real_sample():
    rows = json.loads(CO_REAL.read_text())["rows"]
    assert len(rows) >= 9_000
    assert not any(k in co_rues.SELECT_COLUMNS for k in ("representante_legal", "num_identificacion_representante_legal"))
    assert not any("representante_legal" in r for r in rows)
    out, rep = _pipeline(co_rues.parse(rows, date(2026, 11, 6)), "CO")
    assert out.height > 9_000
    assert out["tax_id_valid_checksum"].mean() > 0.99
    for r in out.head(500).iter_rows(named=True):
        row_to_record(r)


@real_co
def test_co_run_path_offline(monkeypatch, tmp_path):
    """Exercise co_rues.run() (live path) with Socrata answered from the real snapshot — no network."""
    snapshot = json.loads(CO_REAL.read_text())["rows"]
    calls = []

    def fake_get_json(url, params=None):
        calls.append((url, params))
        if url == co_rues.VIEW_URL:
            return {"rowsUpdatedAt": 1793998170, "columns": [{"fieldName": f} for f in co_rues.SELECT_COLUMNS + ["representante_legal"]]}
        if params and params.get("$select") == "count(*)":
            return [{"count": "489041"}]
        assert "representante_legal" not in params["$select"] and "PERSONA NATURAL" in params["$where"] and "nit != '0'" in params["$where"]
        active = "!=" not in params["$where"].split("estado_matricula")[1][:4]
        part = [r for r in snapshot if (r.get("estado_matricula") == "ACTIVA") == active]
        return part[: params["$limit"]]

    monkeypatch.setattr(co_rues.fetch, "get_json", fake_get_json)
    monkeypatch.setattr(co_rues, "raw_dir", lambda c: tmp_path)
    r = co_rues.run("sample")
    out, rep = enforce(r.frame, "CO")
    assert r.rows_read == 10_000 and out.height > 9_000 and rep.blocked_natural_person <= 10  # cédula-derived NITs
    assert r.data_as_of == date(2026, 11, 6) and "489041" in r.notes[1]
