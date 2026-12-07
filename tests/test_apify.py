"""Apify packaging + local dry-run (no token, no SDK) of apify/main.py with PAY_PER_EVENT accounting."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from kyb import db
from tests.test_mcp import syn_db  # noqa: F401  (fixture)

ROOT = Path(__file__).resolve().parents[1]
APIFY = ROOT / "apify"


def _dry_run(db_path: Path, inp: dict, tmp: Path) -> tuple[dict, list[dict]]:
    (tmp / "INPUT.json").write_text(json.dumps(inp))
    env = {k: v for k, v in os.environ.items() if not k.startswith("APIFY_")} | {"KYB_DB_PATH": str(db_path)}
    out = subprocess.run([sys.executable, str(APIFY / "main.py"), "--dry-run", "--input", str(tmp / "INPUT.json"), "--storage", str(tmp / "storage")],
                         capture_output=True, text=True, env=env, timeout=120)
    assert out.returncode == 0, out.stderr
    rows = [json.loads(p.read_text()) for p in sorted((tmp / "storage" / "datasets" / "default").glob("*.json"))]
    return json.loads((tmp / "storage" / "charges.json").read_text()), rows


def test_actor_files_are_consistent():
    actor = json.loads((APIFY / ".actor" / "actor.json").read_text())
    schema = json.loads((APIFY / ".actor" / "input_schema.json").read_text())
    ppe = json.loads((APIFY / ".actor" / "pay_per_event.json").read_text())
    assert actor["actorSpecification"] == 1 and actor["input"] == "./input_schema.json"
    assert (APIFY / ".actor" / actor["dockerfile"]).resolve() == (APIFY / "Dockerfile").resolve()
    assert (APIFY / ".actor" / actor["dockerContextDir"]).resolve() == ROOT
    assert schema["schemaVersion"] == 1 and schema["required"] == ["mode"]
    assert ppe["actor-start"]["eventPriceUsd"] == 0.0 and ppe["company-lookup"]["eventPriceUsd"] == 0.0
    docker = (APIFY / "Dockerfile").read_text()
    assert "kyb.cli ingest --sample" in docker and "kyb.cli doctor" in docker and 'CMD ["python", "apify/main.py"]' in docker


def test_dry_run_lookup_charges_only_found(syn_db, tmp_path):
    inp = {"mode": "lookup", "items": [{"country": "BR", "tax_id": "11.222.333/0001-81"}, {"country": "MX", "tax_id": "AAA080808HL8"},
                                       {"country": "CL", "tax_id": "76.078.580-6"}, {"country": "MX", "tax_id": "GODE561231GR8"}]}
    charges, rows = _dry_run(syn_db, inp, tmp_path)
    assert [r["lookup_status"] for r in rows] == ["found", "found", "not_found", "invalid"]
    assert charges["billable_lookups"] == 2 and charges["total_usd"] == 0.0
    assert charges["charges"][0] == {"event": "actor-start", "count": 1, "usd": 0.0}


def test_dry_run_search(syn_db, tmp_path):
    charges, rows = _dry_run(syn_db, {"mode": "search", "country": "BR", "query": "synth", "maxResults": 5}, tmp_path)
    assert len(rows) == 2 and charges["billable_lookups"] == 2 and charges["total_usd"] == 0.0


def test_dry_run_rejects_bad_input(syn_db, tmp_path):
    (tmp_path / "INPUT.json").write_text(json.dumps({"mode": "lookup", "items": []}))
    out = subprocess.run([sys.executable, str(APIFY / "main.py"), "--dry-run", "--input", str(tmp_path / "INPUT.json"), "--storage", str(tmp_path / "s")],
                         capture_output=True, text=True, env={**os.environ, "KYB_DB_PATH": str(syn_db)}, timeout=60)
    assert out.returncode != 0 and "non-empty `items`" in out.stderr


@pytest.mark.skipif(not db.DB_PATH.exists(), reason="run ./control-app ingest --sample first")
def test_dry_run_on_real_db(tmp_path):
    con = db.connect(read_only=True)
    ids = con.execute("SELECT country, tax_id FROM companies ORDER BY hash(tax_id) LIMIT 120").fetchall()
    con.close()
    charges, rows = _dry_run(db.DB_PATH, {"mode": "lookup", "items": [{"country": c, "tax_id": t} for c, t in ids]}, tmp_path)
    assert len(rows) == 120 and charges["billable_lookups"] == 120 and charges["total_usd"] == 0.0
