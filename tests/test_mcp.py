"""MCP server — real stdio subprocess speaking JSON-RPC 2.0 against a tmp DB (synthetic) and the real DB."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from kyb import db
from kyb.mcp_server import TOOLS, McpServer
from kyb.service import KybService
from tests.test_api import SYN  # noqa: F401  (reuse synthetic rows)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def syn_db(tmp_path):
    from datetime import date

    import polars as pl

    from kyb.connectors.base import finalize

    con = db.connect(tmp_path / "mcp.duckdb")
    for country, rows in SYN.items():
        df = pl.DataFrame({"tax_id": [r[0] for r in rows], "tax_id_formatted": [r[0] for r in rows], "tax_id_valid_checksum": [True] * len(rows),
                           "legal_name": [r[1] for r in rows], "status": [r[2] for r in rows], "tax_risk_flags": [r[3] for r in rows]})
        db.load_country(con, country, finalize(df, country=country, source_name="SYNTHETIC", source_url="https://example.invalid",
                                               data_as_of=date(2026, 1, 1)), staging_dir=tmp_path)
    con.close()
    return tmp_path / "mcp.duckdb"


def _session(db_path: Path, messages: list) -> list[dict]:
    """Spawn `python -m kyb.mcp_server` and exchange newline-delimited JSON-RPC over real stdio pipes."""
    env = {**os.environ, "KYB_DB_PATH": str(db_path), "PYTHONPATH": str(ROOT / "src")}
    payload = "\n".join(m if isinstance(m, str) else json.dumps(m) for m in messages) + "\n"
    out = subprocess.run([sys.executable, "-m", "kyb.mcp_server"], input=payload, capture_output=True, text=True, env=env, timeout=60)
    assert out.returncode == 0, out.stderr
    return [json.loads(line) for line in out.stdout.splitlines() if line.strip()]


def test_stdio_handshake_list_and_calls(syn_db):
    replies = _session(syn_db, [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": {"country": "BR", "tax_id": "11.222.333/0001-81"}}},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "batch_lookup_latam_companies", "arguments": {"items": [
            {"country": "MX", "tax_id": "AAA080808HL8"}, {"country": "CL", "tax_id": "76.078.580-6"}, {"country": "MX", "tax_id": "GODE561231GR8"}]}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "search_latam_companies", "arguments": {"country": "MX", "query": "synth", "risk_score": "HIGH"}}},
        {"jsonrpc": "2.0", "id": 6, "method": "ping"},
    ])
    by_id = {r["id"]: r for r in replies}
    assert len(replies) == 6  # the notification gets no reply
    assert by_id[1]["result"]["protocolVersion"] == "2025-06-18" and "tools" in by_id[1]["result"]["capabilities"]
    assert [t["name"] for t in by_id[2]["result"]["tools"]] == ["lookup_latam_company", "batch_lookup_latam_companies", "search_latam_companies"]
    look = by_id[3]["result"]
    assert look["isError"] is False and look["structuredContent"]["status"] == "found"
    assert json.loads(look["content"][0]["text"])["result"]["legal_name"] == "SYNTH ALFA LTDA"
    batch = by_id[4]["result"]["structuredContent"]
    assert (len(batch["found"]), len(batch["not_found"]), len(batch["invalid"])) == (1, 1, 1)
    assert by_id[5]["result"]["structuredContent"]["results"][0]["tax_risk_flags"][0]["code"] == "MX_SAT_69B_DEFINITIVO"
    assert by_id[6]["result"] == {}


def test_jsonrpc_errors(syn_db):
    replies = _session(syn_db, [
        "{not json",
        {"jsonrpc": "2.0", "id": 1, "method": "does/not/exist"},
        {"jsonrpc": "1.0", "id": 2, "method": "ping"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "nope", "arguments": {}}},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": {"country": "BR"}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": {"country": "AR", "tax_id": "1"}}},
        [{"jsonrpc": "2.0", "id": 6, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/x"}],
    ])
    codes = [r.get("error", {}).get("code") for r in replies[:5]]
    assert codes == [-32700, -32601, -32600, -32602, -32602]
    assert replies[5]["result"]["isError"] is False and replies[5]["result"]["structuredContent"]["status"] == "invalid"
    assert replies[6] == [{"jsonrpc": "2.0", "id": 6, "result": {}}]  # batch request


def test_tool_schemas_are_valid_json_schema_objects():
    for t in TOOLS:
        assert t["inputSchema"]["type"] == "object" and t["inputSchema"]["required"]
        assert t["annotations"]["readOnlyHint"] is True


def test_missing_db_is_tool_error(tmp_path):
    r = McpServer(KybService(tmp_path / "missing.duckdb")).call_tool("lookup_latam_company", {"country": "BR", "tax_id": "1"})
    assert r["isError"] is True


@pytest.mark.skipif(not db.DB_PATH.exists(), reason="run ./control-app ingest --sample first")
def test_mcp_on_real_db_finds_sat_ghost_company():
    con = db.connect(read_only=True)
    ghost = con.execute("SELECT tax_id FROM companies WHERE country='MX' AND status_raw='SAT 69-B: DEFINITIVO' ORDER BY tax_id LIMIT 1").fetchone()[0]
    con.close()
    replies = _session(db.DB_PATH, [{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                     "params": {"name": "lookup_latam_company", "arguments": {"country": "MX", "tax_id": ghost}}}])
    rec = replies[0]["result"]["structuredContent"]["result"]
    assert rec["risk_score"] == "HIGH" and rec["provenance"]["source_url"].startswith("http://omawww.sat.gob.mx")


def test_malformed_jsonrpc_and_tool_arg_types_return_rpc_errors_without_crash(syn_db):
    replies = _session(syn_db, [
        {"jsonrpc": "2.0", "id": 1, "method": 123},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": ["not-an-object"]},
        {"jsonrpc": "2.0", "method": "notifications/initialized", "params": "bad-params"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": ["bad"]}},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": {"country": 123, "tax_id": "1"}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "lookup_latam_company", "arguments": {"country": "BR", "tax_id": 999}}},
        {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "batch_lookup_latam_companies", "arguments": {"items": ["bad"]}}},
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "batch_lookup_latam_companies", "arguments": {"items": [{"country": 1, "tax_id": "2"}]}}},
        {"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "search_latam_companies", "arguments": {"country": 123, "query": "synth"}}},
        {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": "search_latam_companies", "arguments": {"country": "MX", "query": "synth", "limit": "10"}}},
        {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "search_latam_companies", "arguments": {"country": "MX", "query": "synth", "limit": True}}},
        {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "search_latam_companies", "arguments": {"country": "MX", "query": "synth", "risk_score": 5}}},
        [],
    ])
    by_id = {r["id"]: r for r in replies if r.get("id") is not None}
    assert by_id[1]["error"]["code"] == -32600
    for mid in range(2, 12):
        assert by_id[mid]["error"]["code"] == -32602
    assert replies[-1]["error"]["code"] == -32600
