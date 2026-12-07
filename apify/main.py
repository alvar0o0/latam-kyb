"""Apify actor entry point — PAY_PER_EVENT (actor-start + company-lookup).

Platform mode: uses the `apify` SDK (Actor.get_input / push_data / charge).
Local dry-run (no token / no SDK, used by tests): `python apify/main.py --dry-run --input input.json`
writes results to apify/storage/datasets/default/ and the would-be charges to apify/storage/charges.json.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent / "src"))  # local runs from a checkout

from kyb.service import KybService  # noqa: E402

MAX_ITEMS = 1000
EVENTS = json.loads((ROOT / ".actor" / "pay_per_event.json").read_text())


def validate_input(inp: dict[str, Any]) -> dict[str, Any]:
    mode = inp.get("mode", "lookup")
    if mode not in ("lookup", "search"):
        raise ValueError("mode must be 'lookup' or 'search'")
    if mode == "lookup":
        items = inp.get("items") or []
        if not isinstance(items, list) or not items:
            raise ValueError("lookup mode needs a non-empty `items` array")
        if len(items) > MAX_ITEMS:
            raise ValueError(f"max {MAX_ITEMS} items per run")
        if not all(isinstance(i, dict) and {"country", "tax_id"} <= set(i) for i in items):
            raise ValueError("each item needs `country` and `tax_id`")
    else:
        if inp.get("country") not in ("BR", "CO", "MX", "CL") or len(str(inp.get("query") or "")) < 2:
            raise ValueError("search mode needs `country` (BR|CO|MX|CL) and `query` (>= 2 chars)")
    return {**inp, "mode": mode}


def process(inp: dict[str, Any], service: KybService) -> tuple[list[dict[str, Any]], int]:
    """Pure business logic -> (dataset rows, number of billable company-lookup events)."""
    inp = validate_input(inp)
    rows: list[dict[str, Any]] = []
    if inp["mode"] == "lookup":
        items = inp["items"]
        for start in range(0, len(items), 100):
            res = service.batch(items[start : start + 100])
            rows += [{"lookup_status": "found", **r} for r in res["found"]]
            rows += [{"lookup_status": "not_found", **r} for r in res["not_found"]]
            rows += [{"lookup_status": "invalid", **r} for r in res["invalid"]]
    else:
        found = service.search(country=inp["country"], q=inp["query"], risk=inp.get("riskScore"), limit=int(inp.get("maxResults", 20)))
        rows = [{"lookup_status": "found", **r} for r in found]
    billable = sum(1 for r in rows if r["lookup_status"] == "found")
    return rows, billable


# ----------------------------------------------------------------------------- local dry-run
def run_dry(input_path: Path, storage: Path) -> dict[str, Any]:
    service = KybService()
    charges = [{"event": "actor-start", "count": 1, "usd": EVENTS["actor-start"]["eventPriceUsd"]}]
    rows, billable = process(json.loads(input_path.read_text()), service)
    ds = storage / "datasets" / "default"
    ds.mkdir(parents=True, exist_ok=True)
    for old in ds.glob("*.json"):
        old.unlink()
    for i, r in enumerate(rows, 1):
        (ds / f"{i:09d}.json").write_text(json.dumps(r, ensure_ascii=False, indent=1))
    if billable:
        charges.append({"event": "company-lookup", "count": billable, "usd": round(billable * EVENTS["company-lookup"]["eventPriceUsd"], 4)})
    summary = {"rows": len(rows), "billable_lookups": billable, "charges": charges, "total_usd": round(sum(c["usd"] for c in charges), 4)}
    (storage / "charges.json").write_text(json.dumps(summary, indent=1))
    return summary


# ----------------------------------------------------------------------------- Apify platform
async def run_platform() -> None:
    from apify import Actor

    async with Actor:
        await Actor.charge(event_name="actor-start")
        inp = await Actor.get_input() or {}
        try:
            rows, _ = process(inp, KybService())
        except ValueError as exc:
            await Actor.fail(status_message=f"Invalid input: {exc}")
            return
        for r in rows:  # push + charge atomically; only FOUND companies are billable
            await Actor.push_data(r, charged_event_name="company-lookup" if r["lookup_status"] == "found" else None)
        Actor.log.info("Done: %d rows (%d billable lookups)", len(rows), sum(r["lookup_status"] == "found" for r in rows))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="local run without Apify token/SDK")
    ap.add_argument("--platform", action="store_true", help="force the Apify SDK code path (local storage if no token)")
    ap.add_argument("--input", type=Path, default=ROOT / "storage" / "key_value_stores" / "default" / "INPUT.json")
    ap.add_argument("--storage", type=Path, default=ROOT / "storage")
    args = ap.parse_args()
    on_platform = args.platform or os.environ.get("APIFY_IS_AT_HOME") or os.environ.get("APIFY_TOKEN")
    if args.dry_run or not on_platform:
        print(json.dumps(run_dry(args.input, args.storage), indent=1))
    else:
        asyncio.run(run_platform())


if __name__ == "__main__":
    main()
