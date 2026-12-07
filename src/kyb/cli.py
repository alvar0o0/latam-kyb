"""A-Stack verification CLI (`./control-app <command>`): doctor, ingest, demo, serve, test, benchmark, status."""

from __future__ import annotations

import argparse
import json
import logging
import platform
import re
import statistics
import subprocess
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path

from rich.console import Console
from rich.table import Table

ROOT = Path(__file__).resolve().parents[2]
console = Console(width=max(150, Console().width))
COUNTRIES = ("BR", "CO", "MX", "CL")


def _ok(flag: bool) -> str:
    return "[green]PASS[/]" if flag else "[red]FAIL[/]"


def _pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


# ----------------------------------------------------------------------------- doctor
def cmd_doctor(args: argparse.Namespace) -> int:
    import duckdb
    import fastapi
    import httpx
    import polars
    import pydantic

    from kyb import audit, contracts, db

    rows: list[tuple[str, bool, str]] = []
    rows.append(("Python >= 3.12", sys.version_info >= (3, 12), platform.python_version()))
    rows.append(("Dependencias", True, f"polars {polars.__version__} · duckdb {duckdb.__version__} · pydantic {pydantic.__version__} · "
                                       f"fastapi {fastapi.__version__} · httpx {httpx.__version__}"))
    srcs = contracts.load_contracts()["sources"]
    rows.append(("Contratos de esquema", len(srcs) >= 9, f"{len(srcs)} fuentes · v{contracts.load_contracts()['version']}"))
    fails = audit.privacy_selftest()
    rows.append(("Cortafuegos (autotest sintético)", not fails, "; ".join(fails) or "CPF/PF/MEI/RUT<50M/RFC física bloqueados"))
    llm = audit.zero_llm_audit()
    rows.append(("Zero-LLM en runtime", not llm, "; ".join(llm) or "0 imports de SDKs LLM / 0 API keys IA en src/kyb"))

    if not db.DB_PATH.exists():
        rows.append(("DuckDB", False, f"{db.DB_PATH} no existe — ejecuta ./control-app ingest --sample"))
    else:
        con = db.connect(read_only=True)
        st, runs = db.stats(con), {r["country"]: r for r in db.latest_runs(con)}
        rows.append(("DuckDB", True, f"{db.DB_PATH.relative_to(ROOT)} · {st['total_companies']:,} empresas · "
                                     f"{db.DB_PATH.stat().st_size / 1e6:.1f} MB"))
        for c in COUNTRIES:
            info, run = st["countries"].get(c), runs.get(c)
            healthy = bool(info and info["companies"] > 0 and run and run["status"] == "ok")
            age = (date.today() - info["data_as_of"]).days if info else None
            detail = (f"{info['companies']:,} filas · data_as_of {info['data_as_of']} ({age} d) · último run {run['status']} "
                      f"{run['started_at']:%Y-%m-%d %H:%M} · bloqueadas {run['rows_blocked_privacy']:,} · redactadas {run['rows_redacted_privacy']:,}"
                      if info and run else "sin datos")
            rows.append((f"País {c}", healthy and (age or 0) < 400, detail))
        pa = audit.privacy_audit(con)
        rows.append(("Auditoría privacidad sobre DB", not any(pa.values()), " · ".join(f"{k}={v}" for k, v in pa.items())))
        con.close()

    if args.online:
        from kyb import fetch

        for name, spec in contracts.load_contracts()["sources"].items():
            if "{" in spec["url"]:
                continue
            try:
                with fetch.client() as c:
                    r = c.head(spec["url"], timeout=20)
                rows.append((f"Online {name}", r.status_code < 400, f"HTTP {r.status_code} · {r.headers.get('content-length', '?')} B"))
            except httpx.HTTPError as exc:
                rows.append((f"Online {name}", False, f"{type(exc).__name__}"))

    t = Table(title="latam-kyb · doctor")
    t.add_column("Check"), t.add_column("Estado"), t.add_column("Detalle", overflow="fold")
    for name, flag, detail in rows:
        t.add_row(name, _ok(flag), detail)
    console.print(t)
    failed = [n for n, f, _ in rows if not f]
    console.print(f"[bold]{'OK' if not failed else 'FALLÓ: ' + ', '.join(failed)}[/]")
    return 1 if failed else 0


# ----------------------------------------------------------------------------- ingest
def cmd_ingest(args: argparse.Namespace) -> int:
    from kyb import fetch, pipeline

    countries = list(COUNTRIES) if args.country == "ALL" else [args.country]
    mode = "full" if args.full else "sample"
    console.print(f"[bold]Ingesta {mode}[/] · países {countries} · presupuesto red "
                  f"{'150 MB' if mode == 'sample' else 'sin límite'} · refresh={args.refresh}")
    t0 = time.perf_counter()
    if args.swap:  # blue/green: never take the write lock on the file the API is serving
        import os
        import shutil

        from kyb import db

        nxt = db.DB_PATH.with_name("kyb.next.duckdb")
        nxt.unlink(missing_ok=True)
        if db.DB_PATH.exists():
            shutil.copy2(db.DB_PATH, nxt)
        reports = pipeline.ingest(countries, mode=mode, refresh=args.refresh, db_path=nxt)
        if all(r.status == "ok" for r in reports):
            os.replace(nxt, db.DB_PATH)  # atomic rename; API reconnects on inode change
            console.print(f"[green]swap atómico → {db.DB_PATH.relative_to(ROOT)}[/]")
        else:
            console.print(f"[red]ingesta con fallos: se conserva la base en servicio; candidata en {nxt.name}[/]")
    else:
        reports = pipeline.ingest(countries, mode=mode, refresh=args.refresh)
    t = Table(title=f"Ingesta {mode} — {time.perf_counter() - t0:.1f}s · red total {fetch.METER.used / 1e6:.1f} MB")
    for col in ("País", "Estado", "Leídas", "Bloqueadas (PN)", "Redactadas", "PII scrub", "Cargadas", "Red MB", "data_as_of", "s"):
        t.add_column(col)
    for r in reports:
        t.add_row(r.country, "[green]ok[/]" if r.status == "ok" else "[red]failed[/]", f"{r.rows_read:,}", f"{r.rows_blocked_privacy:,}",
                  f"{r.rows_redacted_privacy:,}", f"{r.rows_pii_scrubbed:,}", f"{r.rows_loaded:,}", f"{r.bytes_downloaded / 1e6:.1f}",
                  str(r.data_as_of), f"{r.duration_s:.1f}")
    console.print(t)
    for r in reports:
        for n in r.notes:
            console.print(f"  [dim]{r.country}[/] {n}")
        if r.error:
            console.print(f"  [red]{r.country} ERROR[/] {r.error}")
    return 0 if all(r.status == "ok" for r in reports) else 1


# ----------------------------------------------------------------------------- demo
DEMO_QUERIES = {
    "BR": "country='BR' AND status='ACTIVE' AND NOT privacy_redacted AND corporate_address IS NOT NULL",
    "CO": "country='CO' AND status='ACTIVE' AND tax_id_valid_checksum AND industry_code IS NOT NULL AND tax_risk_flags = '[]' AND legal_name LIKE '%S.A%'",
    "MX": "country='MX' AND status_raw='SAT 69-B: DEFINITIVO' AND tax_id_valid_checksum",
    "CL": "country='CL' AND status='ACTIVE' AND corporate_address IS NOT NULL AND industry_code IS NOT NULL",
}


def cmd_demo(args: argparse.Namespace) -> int:
    from kyb import db
    from kyb.connectors.base import row_to_record
    from kyb.privacy import assert_record_clean

    if not db.DB_PATH.exists():
        console.print("[red]No hay base. Ejecuta ./control-app ingest --sample[/]")
        return 1
    con = db.connect(read_only=True)
    t = Table(title="Demo — 4 empresas REALES (1 por país) desde registros oficiales", show_lines=True)
    for col in ("País", "Tax ID", "Razón social", "Estado", "Industria", "Ciudad/Región", "Riesgo · flags", "Fuente · as-of", "Lookup"):
        t.add_column(col, overflow="fold")
    ok = True
    con.execute("SELECT count(*) FROM companies").fetchone()  # warm-up: lookups below are measured on a hot connection
    for c in COUNTRIES:
        pick = con.execute(f"SELECT country, tax_id FROM companies WHERE {DEMO_QUERIES[c]} ORDER BY tax_id LIMIT 1").fetchone()
        if not pick:
            ok = False
            t.add_row(c, "-", "[red]sin candidato[/]", *[""] * 6)
            continue
        t0 = time.perf_counter()
        row = db.get_company(con, *pick)
        ms = (time.perf_counter() - t0) * 1000
        rec = row_to_record(row)  # Pydantic contract validation on the served record
        assert_record_clean(row)
        flags = ", ".join(f.code for f in rec.tax_risk_flags) or "—"
        t.add_row(c, rec.tax_id_formatted + (" ✓" if rec.tax_id_valid_checksum else " ✗"), rec.legal_name, f"{rec.status}\n{rec.status_raw}",
                  f"{rec.industry_code or '—'} {rec.industry_description or ''}", f"{rec.city or '—'} / {rec.state_region or '—'}",
                  f"{rec.risk_score} · {flags}", f"{rec.provenance.source_name}\n{rec.provenance.source_url}\nas-of {rec.provenance.data_as_of}",
                  f"{ms:.2f} ms")
    console.print(t)

    red = con.execute("SELECT * FROM companies WHERE country='BR' AND privacy_redacted AND legal_name LIKE '%***.***.***-**%' ORDER BY tax_id LIMIT 1").fetchone()
    cols = [d[0] for d in con.description]  # type: ignore[union-attr]
    p = Table(title="Cortafuegos de privacidad — ejemplo real redactado + filas rechazadas en la última ingesta")
    p.add_column("Qué"), p.add_column("Detalle", overflow="fold")
    if red:
        r = dict(zip(cols, red))
        p.add_row("Registro BR MEI/EI (natureza 2135) servido", f"{r['tax_id']} · legal_name='{r['legal_name']}' (CPF enmascarado) · "
                  f"corporate_address={r['corporate_address']} · privacy_redacted={r['privacy_redacted']}")
    for run in db.latest_runs(con):
        p.add_row(f"Rechazadas {run['country']}", f"{run['rows_blocked_privacy']:,} personas naturales bloqueadas · "
                  f"{run['rows_redacted_privacy']:,} redactadas · {run['rows_pii_scrubbed']:,} con CPF/e-mail enmascarado")
    console.print(p)
    con.close()
    return 0 if ok else 1


# ----------------------------------------------------------------------------- benchmark
def _bench_duckdb(n: int) -> dict:
    from kyb import db

    con = db.connect(read_only=True)
    ids = con.execute(f"SELECT country, tax_id FROM companies ORDER BY hash(country || tax_id) LIMIT {n}").fetchall()
    lat = []
    for c, tid in ids:
        t0 = time.perf_counter()
        assert db.get_company(con, c, tid) is not None
        lat.append((time.perf_counter() - t0) * 1000)
    batch = []
    for i in range(10):
        chunk = ids[i * 20 : i * 20 + 50] or ids[:50]
        t0 = time.perf_counter()
        assert len(db.get_many(con, chunk)) == len(set(chunk))
        batch.append((time.perf_counter() - t0) * 1000)
    con.close()
    return {"ids": ids, "single": lat, "batch50": batch}


def _bench_http(ids: list, port: int = 8765) -> dict | None:
    import httpx

    try:
        import kyb.api  # noqa: F401
    except ImportError:
        return None
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "kyb.api:app", "--port", str(port), "--log-level", "warning"],
                            cwd=ROOT, env={**__import__("os").environ, "KYB_API_KEYS": "", "RAPIDAPI_PROXY_SECRET": "", "KYB_ALLOW_UNAUTHENTICATED": "1"})
    try:
        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10) as c:
            for _ in range(100):
                try:
                    if c.get("/health").status_code == 200:
                        break
                except httpx.TransportError:
                    time.sleep(0.1)
            for c_, tid in ids[:10]:  # warm-up
                c.get(f"/v1/company/{c_}/{tid}")
            lat = []
            for c_, tid in ids:
                t0 = time.perf_counter()
                r = c.get(f"/v1/company/{c_}/{tid}")
                lat.append((time.perf_counter() - t0) * 1000)
                assert r.status_code == 200, (c_, tid, r.status_code, r.text[:200])
            batch = []
            for i in range(10):
                items = [{"country": a, "tax_id": b} for a, b in (ids[i * 20 : i * 20 + 50] or ids[:50])]
                t0 = time.perf_counter()
                r = c.post("/v1/batch", json={"items": items})
                batch.append((time.perf_counter() - t0) * 1000)
                assert r.status_code == 200 and len(r.json()["found"]) == len(items)
        return {"single": lat, "batch50": batch}
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def cmd_benchmark(args: argparse.Namespace) -> int:
    res = _bench_duckdb(args.n)
    http = _bench_http(res["ids"])
    t = Table(title=f"Benchmark — {len(res['ids'])} lookups reales (mezcla BR/CO/MX/CL)")
    for col in ("Capa", "Operación", "p50 ms", "p95 ms", "p99 ms", "max ms", "Objetivo", "OK"):
        t.add_column(col)
    ok = True
    summary = {}
    for layer, data in (("DuckDB", res), ("FastAPI HTTP", http)):
        if data is None:
            continue
        for op, target in (("single", 50.0), ("batch50", 150.0)):
            v = data[op]
            p95 = _pct(v, 95)
            good = p95 < target
            ok &= good
            summary[f"{layer}:{op}"] = {"p50": round(_pct(v, 50), 2), "p95": round(p95, 2), "p99": round(_pct(v, 99), 2), "n": len(v)}
            t.add_row(layer, "lookup 1 id" if op == "single" else "batch 50 ids", f"{_pct(v, 50):.2f}", f"{p95:.2f}", f"{_pct(v, 99):.2f}",
                      f"{max(v):.2f}", f"p95 < {target:.0f}", _ok(good))
    console.print(t)
    out = ROOT / "data" / "benchmark.json"
    out.write_text(json.dumps({"at": datetime.now(UTC).isoformat(), **summary}, indent=1))
    console.print(f"[dim]guardado en {out.relative_to(ROOT)}[/]")
    return 0 if ok else 1


# ----------------------------------------------------------------------------- test / status / serve
def cmd_test(args: argparse.Namespace) -> int:
    return subprocess.call([sys.executable, "-m", "pytest", "-q", "--tb=short", *args.pytest_args], cwd=ROOT)


def cmd_status(args: argparse.Namespace) -> int:
    progress_path = ROOT / "PROGRESS.md"
    if progress_path.exists():
        text = progress_path.read_text(encoding="utf-8")
        t = Table(title="PROGRESS.md")
        t.add_column("Fase"), t.add_column("Estado")
        for done, title in re.findall(r"^- \[([ x])\] \*\*(Fase \d+ — [^*]+)\*\*", text, re.MULTILINE):
            t.add_row(title.strip(), "[green]✔[/]" if done == "x" else "[yellow]pendiente[/]")
        console.print(t)
        verdicts = re.findall(r"(Ronda \d+.*?→ `(?:APPROVE|REJECT)`)", text)
        for v in verdicts:
            console.print(f"  {v}")
    from kyb import db

    if db.DB_PATH.exists():
        con = db.connect(read_only=True)
        console.print_json(json.dumps(db.stats(con), default=str))
        con.close()
    else:
        console.print(f"[yellow]No DuckDB found at {db.DB_PATH.relative_to(ROOT)} — run ./control-app ingest --sample[/]")
    return 0


def cmd_openapi(args: argparse.Namespace) -> int:
    from kyb.api import app

    out = ROOT / "openapi" / "openapi.json"
    out.parent.mkdir(exist_ok=True)
    spec = app.openapi()
    spec["servers"] = [{"url": args.server}]
    out.write_text(json.dumps(spec, indent=2, ensure_ascii=False) + "\n")
    console.print(f"OpenAPI {spec['openapi']} · {len(spec['paths'])} paths → {out.relative_to(ROOT)}")
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    uvicorn.run("kyb.api:app", host=args.host, port=args.port)
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(prog="control-app", description="latam-kyb — A-Stack verification CLI")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("doctor", help="entorno, DB, contratos, cortafuegos, Zero-LLM y salud de los 4 países")
    d.add_argument("--online", action="store_true", help="además HEAD a las fuentes oficiales")
    i = sub.add_parser("ingest", help="ETL real con detección de schema drift y auditoría")
    g = i.add_mutually_exclusive_group()
    g.add_argument("--sample", action="store_true", default=True)
    g.add_argument("--full", action="store_true")
    i.add_argument("--country", default="ALL", type=str.upper, choices=[*COUNTRIES, "ALL"])
    i.add_argument("--refresh", action="store_true", help="ignorar caché data/raw")
    i.add_argument("--swap", action="store_true", help="blue/green: ingiere en una copia y la reemplaza atómicamente (API en caliente)")
    sub.add_parser("demo", help="4 empresas reales + ejemplo de privacidad + latencia")
    s = sub.add_parser("serve", help="levanta FastAPI")
    s.add_argument("--port", type=int, default=8000)
    s.add_argument("--host", default="127.0.0.1")
    t = sub.add_parser("test", help="suite pytest completa")
    t.add_argument("pytest_args", nargs="*")
    b = sub.add_parser("benchmark", help="p50/p95/p99 de lookups reales en DuckDB y FastAPI")
    b.add_argument("-n", type=int, default=200)
    sub.add_parser("status", help="estado de DuckDB local")
    o = sub.add_parser("openapi", help="exporta openapi/openapi.json (OpenAPI 3.1) para RapidAPI")
    o.add_argument("--server", default="https://api.example.com")
    args = ap.parse_args(argv)
    return {"doctor": cmd_doctor, "ingest": cmd_ingest, "demo": cmd_demo, "serve": cmd_serve, "test": cmd_test,
            "benchmark": cmd_benchmark, "status": cmd_status, "openapi": cmd_openapi}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
