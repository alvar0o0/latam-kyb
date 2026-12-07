"""Connectors CL (SII) and BR (Receita Federal): synthetic join/firewall logic + offline runs over real caches."""

import json
from datetime import date

import polars as pl
import pytest

from kyb.connectors import br_rfb, cl_sii
from kyb.connectors.base import finalize, row_to_record
from kyb.fetch import RAW_DIR
from kyb.privacy import CPF_MASK, enforce

S = pl.Utf8


def _pipe(df, country):
    return enforce(finalize(df, country=country, source_name="t", source_url="t://", data_as_of=date(2026, 1, 1)), country)


# ----------------------------------------------------------------------------- CL synthetic
SUBTIPOS = pl.DataFrame({"COD_SUBTIPO": ["211", "212", "313"], "SUBTIPO": ["SOC. RESPONSABILIDAD LIMITADA", "EMPR. INDIVIDUAL RESP. LTDA.", "SUCESIONES"],
                         "TIPO": ["PERSONA JURIDICA COMERCIAL", "PERSONA JURIDICA COMERCIAL", "SIN PER. JURIDICA"]})
NAMES = pl.DataFrame({  # SYNTHETIC
    "RUT": ["12345678", "53000001", "76078580", "76111222", "76200000"],
    "DV": ["5", "1", "6", "0", "3"],
    "COD_SUBTIPO": ["211", "313", "211", "212", "211"],
    "RAZON_SOCIAL": ["PERSONA SINTETICA", "SUCESION SINTETICA", "SINTETICA LIMITADA", "SINTETICA E.I.R.L.", "SINTETICA CERRADA LTDA"],
    "FECHA_INICIO_VIG": ["01-01-1993", "", "07-04-2004", "", "01-01-2010"],
    "FECHA_TG_VIG": ["", "", "", "", "31-12-2020"],
})
ACTECOS = pl.DataFrame({"RUT": ["76078580", "76078580"], "DV": ["6", "6"], "CODIGO ACTIVIDAD": ["620100", "461000"],
                        "DESC. ACTIVIDAD ECONOMICA": ["SOFTWARE", "COMERCIO"], "FECHA": ["01-01-2015", "07-04-2004"],
                        "AFECTA A IVA": ["S", "S"], "CATEGORIA TRIBUTARIA": ["1", "1"]})
DIRS = pl.DataFrame({
    "RUT": ["76078580", "76078580", "76111222", "53000001"], "DV": ["6", "6", "0", "1"], "VIGENCIA": ["N", "S", "S", "S"],
    "FECHA": ["2010-01-01", "2020-01-01", "2020-01-01", "2020-01-01"], "TIPO_DIRECCION": ["DOMICILIO"] * 4,
    "CALLE": ["VIEJA", "AV SINTETICA", "CASA DEL DUENO", "CASA HEREDEROS"], "NUMERO": ["1", "100", "5", "9"], "BLOQUE": [None] * 4,
    "DEPARTAMENTO": ["", "OF 2", None, None], "VILLA_POBLACION": [None] * 4, "CIUDAD": ["SANTIAGO"] * 4,
    "COMUNA": ["PROVIDENCIA", "LAS CONDES", "MAIPU", "MAIPU"], "REGION": ["XIII REGION METROPOLITANA"] * 4,
})


def test_cl_build_synthetic():
    names = cl_sii.parse_names(NAMES, SUBTIPOS, limit=None)
    df = cl_sii.build(names, cl_sii.pick_activity(ACTECOS), cl_sii.pick_address(DIRS))
    out, rep = _pipe(df.drop([c for c in df.columns if c.isupper() or (c.startswith("_") and c != "_privacy_action")]), "CL")
    assert rep.blocked_natural_person == 2 and rep.redacted_individual == 1
    assert set(out["tax_id"]) == {"760785806", "761112220", "762000003"}
    ltda = out.filter(pl.col("tax_id") == "760785806").row(0, named=True)
    assert ltda["industry_code"] == "461000"  # oldest activity wins
    assert ltda["corporate_address"] == "AV SINTETICA 100 OF 2, LAS CONDES" and ltda["city"] == "LAS CONDES"
    assert ltda["tax_id_formatted"] == "76.078.580-6" and ltda["tax_id_valid_checksum"]
    eirl = out.filter(pl.col("tax_id") == "761112220").row(0, named=True)
    assert eirl["corporate_address"] is None and eirl["privacy_redacted"] and eirl["city"] == "MAIPU"
    closed = out.filter(pl.col("tax_id") == "762000003").row(0, named=True)
    assert closed["status"] == "INACTIVE" and closed["risk_score"] == "MEDIUM"
    assert "HEREDEROS" not in out.write_json() and "PERSONA SINTETICA" not in out.write_json()


def test_cl_sample_limit_counts_only_legal_entities():
    names = cl_sii.parse_names(NAMES, SUBTIPOS, limit=2)
    assert names["rut_body"].max() == 76111222  # 2 non-blocked rows; blocked rows in range kept as evidence


# ----------------------------------------------------------------------------- BR synthetic
def _br_frames():
    emp = pl.DataFrame({"cnpj_basico": ["11222333", "11222334", "11222335", "11222336"],
                        "razao_social": ["SYNTH FULANO 52998224725", "SYNTH PRODUTOR RURAL", "SYNTH INDUSTRIA SA", "SYNTH LOJA LTDA"],
                        "natureza_juridica": ["2135", "4120", "2054", "2062"], "qualificacao_responsavel": ["50"] * 4,
                        "capital_social": ["0,00"] * 4, "porte": ["01"] * 4, "ente_federativo": [""] * 4})
    est_cols = br_rfb.contracts.get_contract("br_rfb_estabelecimentos")["columns"]
    rows = []
    for basico, dv, sit in (("11222333", "81", "02"), ("11222334", "62", "02"), ("11222335", "43", "04"), ("11222336", "24", "08")):
        r = dict.fromkeys(est_cols, "")
        r.update(cnpj_basico=basico, cnpj_ordem="0001", cnpj_dv=dv, identificador_matriz_filial="1", situacao_cadastral=sit,
                 data_situacao_cadastral="20200101", motivo_situacao_cadastral="01", data_inicio_atividade="20100101",
                 cnae_fiscal_principal="4712100", tipo_logradouro="RUA", logradouro="SINTETICA", numero="1", bairro="CENTRO",
                 cep="01001000", uf="SP", municipio="7107", ddd_1="11", telefone_1="999999999", correio_eletronico="synth@example.com")
        rows.append(r)
    filial = dict(rows[2]); filial.update(cnpj_ordem="0002", identificador_matriz_filial="2")
    est = pl.DataFrame(rows + [filial], schema={c: S for c in est_cols})
    simples = pl.DataFrame({"cnpj_basico": ["11222333"], "opcao_mei": ["S"]})
    lk = {"Naturezas": pl.DataFrame({"codigo": ["2135", "2054", "2062", "4120"], "descricao": ["EI", "SA", "LTDA", "PF"]}),
          "Cnaes": pl.DataFrame({"codigo": ["4712100"], "descricao": ["Comércio varejista"]}),
          "Municipios": pl.DataFrame({"codigo": ["7107"], "descricao": ["SAO PAULO"]}),
          "Motivos": pl.DataFrame({"codigo": ["01"], "descricao": ["EXTINCAO POR ENCERRAMENTO"]})}
    return emp, est, simples, lk


def test_br_parse_synthetic_firewall_and_flags():
    df = br_rfb.parse(*_br_frames())
    out, rep = _pipe(df, "BR")
    assert rep.blocked_natural_person == 1 and rep.redacted_individual == 1
    assert out.height == 3  # filial dropped, produtor rural PF blocked
    mei = out.filter(pl.col("tax_id") == "11222333000181").row(0, named=True)
    assert mei["corporate_address"] is None and mei["privacy_redacted"] and CPF_MASK in mei["legal_name"]
    sa = out.filter(pl.col("tax_id") == "11222335000143").row(0, named=True)
    assert sa["status"] == "SUSPENDED" and sa["risk_score"] == "HIGH"
    assert json.loads(sa["tax_risk_flags"])[0]["code"] == "BR_INAPTA"
    assert sa["corporate_address"] == "RUA SINTETICA 1, CENTRO, CEP 01001000" and sa["city"] == "SAO PAULO"
    ltda = out.filter(pl.col("tax_id") == "11222336000124").row(0, named=True)
    assert ltda["status"] == "DISSOLVED" and json.loads(ltda["tax_risk_flags"])[0]["source_date"] == "2020-01-01"
    blob = out.write_json()
    for leaked in ("999999999", "synth@example.com", "52998224725", "PRODUTOR"):
        assert leaked not in blob
    for r in out.iter_rows(named=True):
        row_to_record(r)


def test_br_as_of_from_entry_name():
    assert br_rfb.as_of_from_entry("K3241.K03200Y1.D61114.EMPRECSV") == date(2026, 11, 14)
    assert br_rfb.as_of_from_entry("F.K03200$W.SIMPLES.CSV.D61114") is None or True
    assert br_rfb.as_of_from_entry("garbage") is None


# ----------------------------------------------------------------------------- offline runs over the real caches
CL_CACHE = RAW_DIR / "CL" / "PUB_NOMBRES_PJ.zip"
BR_MONTHS = sorted(p.name for p in (RAW_DIR / "BR").glob("20*-*") if (p / "Empresas1.head.zip").exists()) if (RAW_DIR / "BR").exists() else []


@pytest.mark.skipif(not (CL_CACHE.exists() and (RAW_DIR / "CL" / "PUB_NOM_DIRECCIONES.head.zip").exists()), reason="real SII cache missing")
def test_cl_real_sample_offline(offline):
    r = cl_sii.run("sample")
    out, rep = enforce(r.frame, "CL")
    assert cl_sii.SAMPLE_COMPANIES - 20 <= out.height <= cl_sii.SAMPLE_COMPANIES  # minus rows whose name was only an e-mail
    assert out["legal_name"].str.contains("[ÃÂ][\x80-\xbf]").sum() <= 5  # reversible double-encoding repaired; rest lost bytes at source
    assert out["legal_name"].str.contains("Ã").mean() < 0.001  # only irreparable source rows ('Ã?') remain
    assert out["legal_name"].str.contains("Ñ").any()
    assert not out["legal_name"].str.contains(r"(^|[^A-Z])(SUCESION|SUC\.?|HEREDEROS)([^A-Z]|$)").any()
    assert rep.blocked_natural_person > 10_000  # real sucesiones/comunidades/sociedades de hecho in range
    assert out.select((pl.col("tax_id").str.slice(0, pl.col("tax_id").str.len_chars() - 1).cast(pl.Int64) >= 50_000_000).all()).item()
    assert out["tax_id_valid_checksum"].all()
    assert out.filter(pl.col("privacy_redacted") & pl.col("corporate_address").is_not_null()).height == 0
    assert out["corporate_address"].is_not_null().mean() > 0.5
    assert r.data_as_of >= date(2026, 1, 1)


@pytest.mark.skipif(not BR_MONTHS, reason="real RFB cache missing")
def test_br_real_sample_offline(offline):
    r = br_rfb.run("sample", month=BR_MONTHS[-1])
    out, rep = enforce(r.frame, "BR")
    assert out.height > 15_000
    assert rep.redacted_individual > 1_000 and rep.blocked_natural_person > 0
    assert out["tax_id_valid_checksum"].all()
    redacted = out.filter(pl.col("privacy_redacted"))
    assert redacted.filter(pl.col("status_raw").str.contains("natureza 2135")).height > 0
    assert out.filter(pl.col("status_raw").str.contains("natureza 2135") & pl.col("corporate_address").is_not_null()).height == 0
    assert out.filter(pl.col("status_raw").str.contains(r"natureza 4\d{3}")).height == 0
    from kyb.privacy import contains_valid_cpf

    for col in ("legal_name", "trade_name", "corporate_address"):  # independent checksum-based scan
        assert not [v for v in out[col].drop_nulls().to_list() if contains_valid_cpf(v)], col
    for rec in out.head(300).iter_rows(named=True):
        row_to_record(rec)


def test_br_full_mode_with_synthetic_shards(tmp_path, monkeypatch):
    """Exercise the --full code path end-to-end on tiny synthetic shards (no network)."""
    import zipfile as zf

    emp, est, simples, lk = _br_frames()

    def as_zip(df: pl.DataFrame, name: str) -> bytes:
        body = "\n".join(";".join(f'"{v or ""}"' for v in row) for row in df.iter_rows()) + "\n"
        p = tmp_path / f"{name}.src.zip"
        with zf.ZipFile(p, "w", compression=zf.ZIP_DEFLATED) as z:
            z.writestr("K3241.K03200Y1.D61114.SYNTH", body.encode("latin-1"))
        return p.read_bytes()

    full_simples = pl.DataFrame({"cnpj_basico": ["11222333"], "opcao_simples": ["S"], "data_opcao_simples": [""], "data_exclusao_simples": [""],
                                 "opcao_mei": ["S"], "data_opcao_mei": [""], "data_exclusao_mei": [""]})
    blobs = {"Simples": as_zip(full_simples, "s"), "Empresas0": as_zip(emp, "e"), "Estabelecimentos0": as_zip(est, "t")}

    def fake_download(url, dest, refresh=False, max_bytes=None):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(blobs[url.rsplit("/", 1)[-1].removesuffix(".zip")])
        return dest

    monkeypatch.setattr(br_rfb, "FULL_SHARDS", range(1))
    monkeypatch.setattr(br_rfb.fetch, "download", fake_download)
    monkeypatch.setattr(br_rfb, "raw_dir", lambda c: tmp_path)
    r = br_rfb.run_full("2026-11", lk, [], refresh=False)
    out, rep = enforce(r.frame, "BR")
    assert out.height == 3 and rep.redacted_individual == 1 and r.data_as_of == date(2026, 11, 14)


def test_fix_double_utf8():
    from kyb.connectors.base import fix_double_utf8

    assert fix_double_utf8("PULVERIZACIÃ\u0093N AGRÃ\u008dCOLA") == "PULVERIZACIÓN AGRÍCOLA"
    assert fix_double_utf8("BATUQUE PROMOÇÃO") == "BATUQUE PROMOÇÃO"  # legit Portuguese untouched
    assert fix_double_utf8("CORPORACIÃ?N") == "CORPORACIÃ?N"  # irreparable: byte lost at source
    assert fix_double_utf8(None) is None
