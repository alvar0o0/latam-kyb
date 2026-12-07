"""Lightweight MCP server — JSON-RPC 2.0 over stdio (newline-delimited), zero extra dependencies.

Tools (deterministic, read-only, backed by the same KybService as the REST API):
  1. lookup_latam_company(country, tax_id)
  2. batch_lookup_latam_companies(items)
  3. search_latam_companies(country, query, risk_score?, limit?)

Run: `uv run python -m kyb.mcp_server` (Claude Desktop / any MCP client: command + args, stdio transport).
"""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO

from kyb import __version__
from kyb.service import MAX_BATCH, MAX_SEARCH, InvalidInput, KybService

SUPPORTED_PROTOCOLS = ("2025-06-18", "2025-03-26", "2024-11-05")
COUNTRY_SCHEMA = {"type": "string", "enum": ["BR", "CO", "MX", "CL"], "description": "BR=Brazil CNPJ, CO=Colombia NIT, MX=Mexico RFC, CL=Chile RUT"}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "lookup_latam_company",
        "title": "Look up a LatAm legal entity by tax id",
        "description": "Official-registry KYB record (status, industry, location, tax-risk flags such as SAT 69-B ghost companies) "
                       "for one legal entity in BR/CO/MX/CL. Tax id may be formatted or not; checksum is validated.",
        "inputSchema": {"type": "object", "properties": {"country": COUNTRY_SCHEMA, "tax_id": {"type": "string", "minLength": 1}},
                        "required": ["country", "tax_id"], "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "batch_lookup_latam_companies",
        "title": "Batch KYB lookup (up to 100)",
        "description": f"Look up to {MAX_BATCH} legal entities at once. Returns found / not_found / invalid lists.",
        "inputSchema": {"type": "object", "properties": {"items": {"type": "array", "minItems": 1, "maxItems": MAX_BATCH, "items": {
            "type": "object", "properties": {"country": COUNTRY_SCHEMA, "tax_id": {"type": "string"}}, "required": ["country", "tax_id"]}}},
            "required": ["items"], "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "search_latam_companies",
        "title": "Search LatAm legal entities",
        "description": "Search legal entities by name/trade name (or exact tax id) within a country, optionally filtered by risk score.",
        "inputSchema": {"type": "object", "properties": {
            "country": COUNTRY_SCHEMA, "query": {"type": "string", "minLength": 2},
            "risk_score": {"type": "string", "enum": ["LOW", "MEDIUM", "HIGH"]},
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_SEARCH, "default": 10}},
            "required": ["country", "query"], "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "idempotentHint": True, "openWorldHint": False},
    },
]


class RpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code, self.message = code, message


def _require(args: dict, *names: str) -> None:
    missing = [n for n in names if n not in args]
    if missing:
        raise RpcError(-32602, f"missing required argument(s): {missing}")


class McpServer:
    def __init__(self, service: KybService | None = None):
        self.service = service or KybService()

    # ------------------------------------------------------------------ tools
    def call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if not self.service.available:
            return self._tool_error("database not loaded; run ./control-app ingest --sample")
        try:
            if name == "lookup_latam_company":
                _require(args, "country", "tax_id")
                if not isinstance(args["country"], str) or not isinstance(args["tax_id"], str):
                    raise RpcError(-32602, "country and tax_id must be strings")
                res = self.service.lookup(args["country"], args["tax_id"])
                payload: Any = {"status": res.status, "result": res.as_dict()}
            elif name == "batch_lookup_latam_companies":
                _require(args, "items")
                items = args["items"]
                if not isinstance(items, list) or not items or not all(
                    isinstance(it, dict) and isinstance(it.get("country"), str) and isinstance(it.get("tax_id"), str)
                    for it in items
                ):
                    raise RpcError(-32602, "items must be a non-empty array of {country, tax_id} strings")
                payload = self.service.batch(items)
            elif name == "search_latam_companies":
                _require(args, "country", "query")
                risk = args.get("risk_score")
                limit = args.get("limit", 10)
                if not isinstance(args["country"], str) or not isinstance(args["query"], str):
                    raise RpcError(-32602, "country and query must be strings")
                if risk is not None and not isinstance(risk, str):
                    raise RpcError(-32602, "risk_score must be a string")
                if not isinstance(limit, int) or isinstance(limit, bool):
                    raise RpcError(-32602, "limit must be an integer")
                rows = self.service.search(country=args["country"], q=args["query"], risk=risk, limit=limit)
                payload = {"count": len(rows), "results": rows}
            else:
                raise RpcError(-32602, f"unknown tool: {name}")
        except InvalidInput as exc:
            return self._tool_error(str(exc))
        text = json.dumps(payload, ensure_ascii=False, default=str)
        return {"content": [{"type": "text", "text": text}], "structuredContent": json.loads(text), "isError": False}

    @staticmethod
    def _tool_error(msg: str) -> dict[str, Any]:
        return {"content": [{"type": "text", "text": msg}], "isError": True}

    # ------------------------------------------------------------------ JSON-RPC
    def handle(self, msg: Any) -> dict[str, Any] | None:
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return self._error(msg.get("id") if isinstance(msg, dict) else None, -32600, "invalid request")
        mid, method = msg.get("id"), msg["method"]
        is_notification = "id" not in msg
        raw_params = msg.get("params")
        if raw_params is not None and not isinstance(raw_params, dict):
            return None if is_notification else self._error(mid, -32602, "params must be an object")
        params = raw_params or {}
        try:
            if method == "initialize":
                requested = params.get("protocolVersion")
                result: Any = {
                    "protocolVersion": requested if requested in SUPPORTED_PROTOCOLS else SUPPORTED_PROTOCOLS[0],
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "latam-kyb-mcp", "version": __version__},
                    "instructions": "Deterministic KYB lookups over official BR/CO/MX/CL registries of legal entities. No natural persons.",
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS}
            elif method == "tools/call":
                if not isinstance(params.get("name"), str):
                    raise RpcError(-32602, "params.name is required")
                raw_args = params.get("arguments")
                if raw_args is not None and not isinstance(raw_args, dict):
                    raise RpcError(-32602, "params.arguments must be an object")
                result = self.call_tool(params["name"], raw_args or {})
            elif method.startswith("notifications/"):
                return None
            else:
                raise RpcError(-32601, f"method not found: {method}")
        except RpcError as exc:
            return None if is_notification else self._error(mid, exc.code, exc.message)
        return None if is_notification else {"jsonrpc": "2.0", "id": mid, "result": result}

    @staticmethod
    def _error(mid: Any, code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": message}}

    def serve(self, stdin: TextIO = sys.stdin, stdout: TextIO = sys.stdout) -> None:
        for line in stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                reply: Any = self._error(None, -32700, "parse error")
            else:
                if isinstance(msg, list):
                    reply = self._error(None, -32600, "invalid request") if not msg else [r for r in (self.handle(m) for m in msg) if r]
                else:
                    reply = self.handle(msg)
            if reply:
                stdout.write(json.dumps(reply, ensure_ascii=False, default=str) + "\n")
                stdout.flush()


def main() -> None:
    McpServer().serve()


if __name__ == "__main__":
    main()
