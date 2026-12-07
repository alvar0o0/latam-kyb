"""DuckDB engine, ETL orchestrator, audits and CLI (synthetic frames in tmp DBs + audits over the real DB)."""

from datetime import date

import polars as pl
import pytest

from kyb import audit, cli, db, pipeline
from kyb.connectors.base import ConnectorResult, finalize

REAL_DB = db.DB_PATH.exists()


def _frame(country: str, ids: list[str], action: str = "ALLOW", **extra) -> pl.DataFrame:
    df = pl.DataFrame({"tax_id": ids, "tax_id_formatted": ids, "tax_id_valid_checksum": [True] * len(ids),
                       "legal_name": [f"SYNTH {i}" for i in ids], "corporate_address": ["RUA SINTETICA 1"] * len(ids),
                       "status_raw": [extra.get("status_raw", "")] * len(ids), "_privacy_action": [action] * len(ids)})
    return finalize(df, country=country, source_name="SYNTHETIC", source_url="test://", data_as_of=date(2026, 1, 1))


def _clean(country, ids):
    return _frame(country, ids).drop("_privacy_action")


def test_load_and_query(tmp_path):
    con = db.connect(tmp_path / "t.duckdb")
    assert db.load_country(con, "BR", _clean("BR", ["11222333000181", "11444777000161"]), staging_dir=tmp_path) == 2
    assert db.load_country(con, "MX", _clean("MX", ["AAA080808HL8"]), staging_dir=tmp_path) == 1
    assert db.get_company(con, "BR", "11222333000181")["legal_name"] == "SYNTH 11222333000181"
    assert db.get_company(con, "BR", "00000000000000") is None
    many = db.get_many(con, [("BR", "11444777000161"), ("MX", "AAA080808HL8"), ("CL", "1")])
    assert set(many) == {("BR", "11444777000161"), ("MX", "AAA080808HL8")}
    assert [r["tax_id"] for r in db.search(con, q="synth", country="MX")] == ["AAA080808HL8"]
    st = db.stats(con)
    assert st["total_companies"] == 3 and st["countries"]["BR"]["companies"] == 2
    assert not list(tmp_path.glob("staging_*.parquet"))


def test_reload_is_atomic_and_rolls_back(tmp_path, monkeypatch):
    con = db.connect(tmp_path / "t.duckdb")
    db.load_country(con, "BR", _clean("BR", ["11222333000181"]), staging_dir=tmp_path)
    db.load_country(con, "BR", _clean("BR", ["11444777000161", "11222333000181"]), staging_dir=tmp_path)  # swap, same key reinserted
    assert con.execute("SELECT count(*) FROM companies").fetchone()[0] == 2
    with pytest.raises(ValueError):
        db.load_country(con, "BR", _clean("MX", ["AAA080808HL8"]), staging_dir=tmp_path)
    dup = pl.concat([_clean("BR", ["11222333000181"]), _clean("BR", ["11222333000181"])])
    with pytest.raises(Exception):
        db.load_country(con, "BR", dup, staging_dir=tmp_path)  # PK violation inside the transaction
    assert con.execute("SELECT count(*) FROM companies WHERE country='BR'").fetchone()[0] == 2  # previous data intact


def test_pipeline_applies_firewall_and_isolates_failures(tmp_path, monkeypatch):
    class Fake:
        def __init__(self, frame=None, boom=False):
            self.frame, self.boom = frame, boom

        def run(self, mode, refresh):
            if self.boom:
                raise RuntimeError("synthetic government outage")
            return ConnectorResult("BR", self.frame, self.frame.height, date(2026, 1, 1), {"x": "h"})

    br = pl.concat([_frame("BR", ["11222333000181"]), _frame("BR", ["11444777000161"], "REDACT"), _frame("BR", ["11555888000110"], "BLOCK")])
    monkeypatch.setattr(pipeline, "CONNECTORS", {"BR": Fake(br), "MX": Fake(boom=True)})
    reps = {r.country: r for r in pipeline.ingest(["BR", "MX"], db_path=tmp_path / "p.duckdb")}
    assert reps["BR"].status == "ok" and reps["BR"].rows_loaded == 2
    assert reps["BR"].rows_blocked_privacy == 1 and reps["BR"].rows_redacted_privacy == 1
    assert reps["MX"].status == "failed" and "outage" in reps["MX"].error
    con = db.connect(tmp_path / "p.duckdb")
    assert db.get_company(con, "BR", "11444777000161")["corporate_address"] is None
    assert db.get_company(con, "BR", "11555888000110") is None
    runs = {r["country"]: r for r in db.latest_runs(con)}
    assert runs["MX"]["status"] == "failed" and runs["BR"]["rows_loaded"] == 2


def test_zero_llm_runtime():
    assert audit.zero_llm_audit() == []


def test_privacy_selftest():
    assert audit.privacy_selftest() == []


@pytest.mark.skipif(not REAL_DB, reason="run ./control-app ingest --sample first")
def test_real_db_privacy_audit_all_zero():
    con = db.connect(read_only=True)
    res = audit.privacy_audit(con)
    assert res and all(v == 0 for v in res.values()), res
    st = db.stats(con)
    assert set(st["countries"]) == {"BR", "CO", "MX", "CL"} and all(v["companies"] > 5_000 for v in st["countries"].values())
    assert con.execute("SELECT count(*) FROM companies WHERE source_name = 'SYNTHETIC' OR source_url NOT LIKE 'http%'").fetchone()[0] == 0
    con.close()


@pytest.mark.skipif(not REAL_DB, reason="run ./control-app ingest --sample first")
def test_cli_doctor_demo_status_real():
    assert cli.main(["doctor"]) == 0
    assert cli.main(["demo"]) == 0
    assert cli.main(["status"]) == 0
