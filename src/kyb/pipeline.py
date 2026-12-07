"""ETL orchestrator: connectors (parallel threads) -> privacy firewall -> atomic DuckDB load -> audit log."""

from __future__ import annotations

import logging
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType

from kyb import db, fetch
from kyb.connectors import br_rfb, cl_sii, co_rues, mx_sat69b
from kyb.connectors.base import ConnectorResult, Mode
from kyb.privacy import FirewallReport, enforce

log = logging.getLogger("kyb.pipeline")
CONNECTORS: dict[str, ModuleType] = {"MX": mx_sat69b, "CO": co_rues, "CL": cl_sii, "BR": br_rfb}


@dataclass
class RunReport:
    run_id: str
    country: str
    mode: str
    status: str = "running"
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None
    duration_s: float = 0.0
    rows_read: int = 0
    rows_blocked_privacy: int = 0
    rows_redacted_privacy: int = 0
    rows_pii_scrubbed: int = 0
    rows_loaded: int = 0
    bytes_downloaded: int = 0
    data_as_of: object = None
    contract_hashes: dict = field(default_factory=dict)
    sources: list = field(default_factory=list)
    notes: list = field(default_factory=list)
    error: str | None = None


def _extract(country: str, mode: Mode, refresh: bool) -> tuple[ConnectorResult | None, int, float, str | None]:
    t0 = time.perf_counter()
    try:
        res = CONNECTORS[country].run(mode=mode, refresh=refresh)
        return res, fetch.METER.local_used(), time.perf_counter() - t0, None
    except Exception as exc:  # recorded as a failed run; other countries continue
        log.error("%s extraction failed: %s", country, exc)
        return None, fetch.METER.local_used(), time.perf_counter() - t0, f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=3)}"


def ingest(countries: list[str], mode: Mode = "sample", refresh: bool = False, db_path: Path | None = None) -> list[RunReport]:
    fetch.reset_meter(fetch.SAMPLE_BUDGET_BYTES if mode == "sample" else None)
    run_id = uuid.uuid4().hex[:12]
    reports = {c: RunReport(run_id, c, mode) for c in countries}
    with ThreadPoolExecutor(max_workers=len(countries), thread_name_prefix="kyb") as pool:
        futures = {c: pool.submit(_extract, c, mode, refresh) for c in countries}
        extracted = {c: f.result() for c, f in futures.items()}

    con = db.connect(db_path)
    try:
        for c in countries:
            rep = reports[c]
            res, nbytes, secs, err = extracted[c]
            rep.bytes_downloaded = nbytes
            if res is not None:
                rep.rows_read, rep.data_as_of, rep.contract_hashes = res.rows_read, res.data_as_of, res.contract_hashes
                rep.sources, rep.notes = [asdict(s) for s in res.sources], list(res.notes)
                try:
                    clean, fw = enforce(res.frame, c)
                    _apply_firewall(rep, fw)
                    rep.rows_loaded = db.load_country(con, c, clean, staging_dir=(db_path or db.DB_PATH).parent)
                    rep.status = "ok"
                except Exception as exc:  # firewall violation or load failure: previous data kept (atomic swap)
                    err = f"{type(exc).__name__}: {exc}"
            if err:
                rep.status, rep.error = "failed", err
            rep.finished_at = datetime.now(UTC)
            rep.duration_s = round((rep.finished_at - rep.started_at).total_seconds(), 2)
            rep.notes.append(f"extract_seconds={secs:.1f}")
            db.record_run(con, asdict(rep))
    finally:
        con.close()
    return list(reports.values())


def _apply_firewall(rep: RunReport, fw: FirewallReport) -> None:
    rep.rows_blocked_privacy = fw.blocked_natural_person
    rep.rows_redacted_privacy = fw.redacted_individual
    rep.rows_pii_scrubbed = fw.pii_scrubbed
    rep.notes += fw.notes
