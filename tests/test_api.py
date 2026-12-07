"""REST API: synthetic tmp DB for behaviour + real DB for end-to-end latency/contract checks."""

import json
from datetime import date

import polars as pl
import pytest
from fastapi.testclient import TestClient

from kyb import api, db
from kyb.connectors.base import finalize
from kyb.service import KybService

SYN = {  # SYNTHETIC rows (valid checksums) — only in a tmp DB
    "BR": [("11222333000181", "SYNTH ALFA LTDA", "ACTIVE", "[]"),
           ("11444777000161", "SYNTH BETA ***.***.***-**", "DISSOLVED", '[{"code": "BR_BAIXADA", "severity": "MEDIUM", "description": "x", "source_date": null}]')],
    "CO": [("8001972684", "SYNTH GAMMA S.A.S", "ACTIVE", "[]")],
    "MX": [("AAA080808HL8", "SYNTH DELTA SA DE CV", "UNKNOWN", '[{"code": "MX_SAT_69B_DEFINITIVO", "severity": "HIGH", "description": "x", "source_date": "2018-10-23"}]')],
    "CL": [("60803000K", "SYNTH EPSILON SPA", "ACTIVE", "[]")],
}


@pytest.fixture
def client(tmp_path, monkeypatch):
    con = db.connect(tmp_path / "api.duckdb")
    for country, rows in SYN.items():
        df = pl.DataFrame({"tax_id": [r[0] for r in rows], "tax_id_formatted": [r[0] for r in rows], "tax_id_valid_checksum": [True] * len(rows),
                           "legal_name": [r[1] for r in rows], "status": [r[2] for r in rows], "tax_risk_flags": [r[3] for r in rows],
                           "privacy_redacted": ["***" in r[1] for r in rows]})
        db.load_country(con, country, finalize(df, country=country, source_name="SYNTHETIC", source_url="https://example.invalid",
                                               data_as_of=date(2026, 1, 1)), staging_dir=tmp_path)
    con.close()
    monkeypatch.setattr(api, "service", KybService(tmp_path / "api.duckdb"))
    monkeypatch.delenv("KYB_API_KEYS", raising=False)
    monkeypatch.delenv("RAPIDAPI_PROXY_SECRET", raising=False)
    monkeypatch.setenv("KYB_ALLOW_UNAUTHENTICATED", "1")
    return TestClient(api.app)


def test_health_and_stats(client):
    h = client.get("/health").json()
    assert h["status"] == "ok" and set(h["countries"]) == {"BR", "CO", "MX", "CL"}
    s = client.get("/v1/stats").json()
    assert s["total_companies"] == 5 and s["countries"]["MX"]["risk_score"] == {"HIGH": 1}


@pytest.mark.parametrize(("country", "raw", "tax_id"), [
    ("BR", "11.222.333/0001-81", "11222333000181"), ("BR", "11222333000181", "11222333000181"),
    ("CO", "800197268-4", "8001972684"), ("CO", "800197268", "8001972684"),  # NIT without DV accepted
    ("MX", "aaa-080808-hl8", "AAA080808HL8"), ("CL", "60.803.000-k", "60803000K"),
])
def test_lookup_found_with_normalisation(client, country, raw, tax_id):
    r = client.get(f"/v1/company/{country}/{raw}")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["tax_id"] == tax_id and body["entity_type"] == "LEGAL_ENTITY" and body["provenance"]["source_url"]
    assert body["provenance"]["ingested_at"].endswith(("Z", "+00:00"))  # ISO-8601 UTC
    assert "X-Response-Time-ms" in r.headers


def test_lookup_404_reports_checksum(client):
    r = client.get("/v1/company/BR/00.000.000/0001-91")
    assert r.status_code == 404 and r.json() == {"detail": "not_found", "country": "BR", "tax_id": "00000000000191",
                                                "tax_id_formatted": "00.000.000/0001-91", "tax_id_valid_checksum": True}
    assert client.get("/v1/company/BR/00000000000192").json()["tax_id_valid_checksum"] is False


@pytest.mark.parametrize(("country", "raw"), [
    ("CL", "12.345.678-X"), ("BR", "1234567890123456"), ("MX", "GODE561231GR8"), ("MX", "SYN990231AB3"),
    ("CL", "ABC"), ("CO", "1"), ("CO", "800197268-X"), ("CO", "800197268X"), ("CO", "ABC800197268DEF"),
])
def test_lookup_400_invalid(client, country, raw):
    r = client.get(f"/v1/company/{country}/{raw}")
    assert r.status_code == 400 and r.json()["detail"] == "invalid_tax_id"


def test_unknown_country_422(client):
    assert client.get("/v1/company/AR/123").status_code == 422


def test_batch(client):
    items = [{"country": "BR", "tax_id": "11.222.333/0001-81"}, {"country": "MX", "tax_id": "AAA080808HL8"},
             {"country": "CL", "tax_id": "76.078.580-6"}, {"country": "MX", "tax_id": "GODE561231GR8"}]
    r = client.post("/v1/batch", json={"items": items}).json()
    assert [x["tax_id"] for x in r["found"]] == ["11222333000181", "AAA080808HL8"]
    assert r["not_found"][0]["tax_id"] == "760785806" and r["invalid"][0]["tax_id"] == "GODE561231GR8"
    assert client.post("/v1/batch", json={"items": items * 26}).status_code == 422  # > 100
    assert client.post("/v1/batch", json={"items": []}).status_code == 422
    mixed = client.post("/v1/batch", json={"items": [{"country": "AR", "tax_id": "1"}, items[0]]}).json()
    assert mixed["invalid"][0]["country"] == "AR" and len(mixed["found"]) == 1  # per-item, not whole-batch 422


def test_search_filters(client):
    r = client.get("/v1/search", params={"q": "synth", "risk": "HIGH"}).json()
    assert r["count"] == 1 and r["results"][0]["country"] == "MX"
    assert client.get("/v1/search", params={"country": "BR", "status": "DISSOLVED"}).json()["results"][0]["privacy_redacted"] is True
    assert client.get("/v1/search", params={"limit": 101}).status_code == 422


def test_auth_api_key_and_rapidapi(client, monkeypatch):
    monkeypatch.setenv("KYB_API_KEYS", "k1,k2")
    monkeypatch.setenv("RAPIDAPI_PROXY_SECRET", "proxy-s3cret")
    assert client.get("/v1/stats").status_code == 401
    assert client.get("/v1/stats", headers={"X-API-Key": "bad"}).status_code == 401
    assert client.get("/v1/stats", headers={"X-API-Key": "k2"}).status_code == 200
    assert client.get("/v1/stats", headers={"X-RapidAPI-Proxy-Secret": "proxy-s3cret"}).status_code == 200
    assert client.get("/health").status_code == 200  # health stays public for uptime probes


def test_response_privacy_gate(client, monkeypatch):
    from kyb import privacy

    leaked = {"country": "BR", "tax_id": "11222333000181", "legal_name": "SYNTH 52998224725"}
    with pytest.raises(privacy.PrivacyViolation):
        KybService._serve(leaked)


def test_openapi_31_document(client):
    spec = client.get("/openapi.json").json()
    assert spec["openapi"].startswith("3.1")
    assert {"/health", "/v1/stats", "/v1/company/{country}/{tax_id}", "/v1/batch", "/v1/search"} <= set(spec["paths"])
    assert "LatAmCompanyRecord" in spec["components"]["schemas"]
    assert set(spec["components"]["securitySchemes"]) == {"ApiKeyAuth", "RapidApiProxySecret"}
    assert "security" not in spec["paths"]["/health"]["get"] and spec["paths"]["/v1/batch"]["post"]["security"]


def test_db_missing_returns_503(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "service", KybService(tmp_path / "nope.duckdb"))
    monkeypatch.delenv("KYB_API_KEYS", raising=False)
    monkeypatch.delenv("RAPIDAPI_PROXY_SECRET", raising=False)
    monkeypatch.setenv("KYB_ALLOW_UNAUTHENTICATED", "1")
    c = TestClient(api.app)
    assert c.get("/health").status_code == 503 and c.get("/v1/company/BR/11222333000181").status_code == 503


# ----------------------------------------------------------------------------- real DB
@pytest.mark.skipif(not db.DB_PATH.exists(), reason="run ./control-app ingest --sample first")
def test_real_db_end_to_end(monkeypatch):
    import time

    monkeypatch.delenv("KYB_API_KEYS", raising=False)
    monkeypatch.delenv("RAPIDAPI_PROXY_SECRET", raising=False)
    monkeypatch.setenv("KYB_ALLOW_UNAUTHENTICATED", "1")
    c = TestClient(api.app)
    con = db.connect(read_only=True)
    ids = con.execute("SELECT country, tax_id FROM companies ORDER BY hash(tax_id) LIMIT 100").fetchall()
    ghost = con.execute("SELECT tax_id FROM companies WHERE country='MX' AND tax_risk_flags LIKE '%69B_DEFINITIVO%' LIMIT 1").fetchone()[0]
    con.close()
    lat = []
    for country, tid in ids:
        t0 = time.perf_counter()
        r = c.get(f"/v1/company/{country}/{tid}")
        lat.append((time.perf_counter() - t0) * 1000)
        assert r.status_code == 200
    assert sorted(lat)[94] < 50, sorted(lat)[90:]
    body = c.get(f"/v1/company/MX/{ghost}").json()
    assert body["risk_score"] == "HIGH" and any(f["code"] == "MX_SAT_69B_DEFINITIVO" for f in body["tax_risk_flags"])
    r = c.post("/v1/batch", json={"items": [{"country": a, "tax_id": b} for a, b in ids[:50]]}).json()
    assert len(r["found"]) == 50


def test_service_reconnects_after_blue_green_swap(tmp_path):
    """The API keeps serving while `ingest --swap` atomically replaces the DuckDB file."""
    import os

    from tests.test_db_pipeline import _clean

    live, nxt = tmp_path / "kyb.duckdb", tmp_path / "kyb.next.duckdb"
    con = db.connect(live)
    db.load_country(con, "BR", _clean("BR", ["11222333000181"]), staging_dir=tmp_path)
    con.close()
    svc = KybService(live)
    assert svc.lookup("BR", "11222333000181").status == "found"
    con = db.connect(nxt)  # a writer on another file while the reader is open: no lock conflict
    db.load_country(con, "BR", _clean("BR", ["11444777000161"]), staging_dir=tmp_path)
    con.close()
    os.replace(nxt, live)
    assert svc.lookup("BR", "11444777000161").status == "found"
    assert svc.lookup("BR", "11222333000181").status == "not_found"


def test_auth_fail_closed_when_unconfigured(client, monkeypatch):
    monkeypatch.delenv("KYB_API_KEYS", raising=False)
    monkeypatch.delenv("RAPIDAPI_PROXY_SECRET", raising=False)
    monkeypatch.delenv("KYB_ALLOW_UNAUTHENTICATED", raising=False)
    assert client.get("/health").status_code == 200
    assert client.get("/v1/stats").status_code == 503
    assert client.get("/v1/company/BR/11222333000181").status_code == 503
    assert client.post("/v1/batch", json={"items": [{"country": "BR", "tax_id": "11222333000181"}]}).status_code == 503
    assert client.get("/v1/search", params={"q": "synth"}).status_code == 503

    monkeypatch.setenv("KYB_ALLOW_UNAUTHENTICATED", "0")
    assert client.get("/v1/stats").status_code == 503

    monkeypatch.setenv("KYB_ALLOW_UNAUTHENTICATED", "1")
    assert client.get("/v1/stats").status_code == 200

    # Even with KYB_ALLOW_UNAUTHENTICATED=1, configured keys must still be enforced
    monkeypatch.setenv("KYB_API_KEYS", "k1")
    assert client.get("/v1/stats").status_code == 401
    assert client.get("/v1/stats", headers={"X-API-Key": "k1"}).status_code == 200


def test_stats_cache_reuses_same_generation_and_invalidates_on_swap(tmp_path, monkeypatch):
    import os

    from tests.test_db_pipeline import _clean

    live, nxt = tmp_path / "kyb.duckdb", tmp_path / "kyb.next.duckdb"
    con = db.connect(live)
    db.load_country(con, "BR", _clean("BR", ["11222333000181"]), staging_dir=tmp_path)
    con.close()

    svc = KybService(live)
    calls = 0
    orig_stats = db.stats

    def counting_stats(cur):
        nonlocal calls
        calls += 1
        return orig_stats(cur)

    monkeypatch.setattr(db, "stats", counting_stats)

    s1 = svc.stats()
    s2 = svc.stats()
    assert calls == 1
    assert s1["total_companies"] == 1 and s2["total_companies"] == 1

    con2 = db.connect(nxt)
    db.load_country(con2, "BR", _clean("BR", ["11222333000181", "11444777000161"]), staging_dir=tmp_path)
    con2.close()
    os.replace(nxt, live)

    s3 = svc.stats()
    s4 = svc.stats()
    assert calls == 2
    assert s3["total_companies"] == 2 and s4["total_companies"] == 2
