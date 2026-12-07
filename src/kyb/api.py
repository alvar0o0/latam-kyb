"""FastAPI REST API — RapidAPI / self-serve ready (OpenAPI 3.1), optional API-key auth."""

from __future__ import annotations

import hmac
import os
import time
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from kyb import __version__
from kyb.models import LatAmCompanyRecord
from kyb.service import MAX_BATCH, MAX_SEARCH, InvalidInput, KybService

DESCRIPTION = """
Unified **Know-Your-Business** lookups over official open registries of **legal entities** in
**Brazil (Receita Federal CNPJ)**, **Colombia (RUES)**, **Mexico (SAT 69-B)** and **Chile (SII)**.

* Deterministic (no LLM at runtime), every record carries provenance (`source_url`, `data_as_of`).
* Tax-id normalisation + checksum validation (CNPJ incl. alphanumeric 2026, RUT, NIT DIAN, RFC).
* Tax-risk flags (`MX_SAT_69B_DEFINITIVO`, `BR_INAPTA`, `CO_MATRICULA_CANCELADA`, ...) and `risk_score`.
* Privacy firewall: natural persons are never stored or served (LGPD + Ley 21.719); Brazilian MEI /
  Empresário Individual records have personal address redacted and CPFs masked (`privacy_redacted=true`).

Auth: send `X-API-Key` (direct plans) or call through RapidAPI (`X-RapidAPI-Proxy-Secret`).
"""

Country = Literal["BR", "CO", "MX", "CL"]
service = KybService()

app = FastAPI(
    title="LatAm KYB & Tax-Risk API",
    version=__version__,
    description=DESCRIPTION,
    openapi_tags=[
        {"name": "lookup", "description": "Single and batch company lookups by tax id."},
        {"name": "search", "description": "Filtered company search."},
        {"name": "meta", "description": "Health and dataset statistics."},
    ],
    contact={"name": "latam-kyb"},
    license_info={"name": "Data: official open-data licences of each government; see provenance."},
)


# ----------------------------------------------------------------------------- auth
def _configured_keys() -> set[str]:
    return {k.strip() for k in os.environ.get("KYB_API_KEYS", "").split(",") if k.strip()}


def require_auth(request: Request) -> None:
    """Fail closed unless KYB_API_KEYS, RAPIDAPI_PROXY_SECRET, or KYB_ALLOW_UNAUTHENTICATED=1 is set."""
    keys, proxy = _configured_keys(), os.environ.get("RAPIDAPI_PROXY_SECRET", "").strip()
    if not keys and not proxy:
        if os.environ.get("KYB_ALLOW_UNAUTHENTICATED") == "1":
            return
        raise HTTPException(
            status_code=503,
            detail="authentication not configured; set KYB_API_KEYS, RAPIDAPI_PROXY_SECRET, or KYB_ALLOW_UNAUTHENTICATED=1 for local dev",
        )
    given_key = request.headers.get("x-api-key", "")
    given_proxy = request.headers.get("x-rapidapi-proxy-secret", "")
    if any(hmac.compare_digest(given_key, k) for k in keys) or (proxy and hmac.compare_digest(given_proxy, proxy)):
        return
    raise HTTPException(status_code=401, detail="missing or invalid API key (X-API-Key or X-RapidAPI-Proxy-Secret)")


Auth = Depends(require_auth)


def custom_openapi() -> dict:
    """Declare both auth headers so RapidAPI / codegen clients know about them."""
    if app.openapi_schema:
        return app.openapi_schema
    from fastapi.openapi.utils import get_openapi

    spec = get_openapi(title=app.title, version=app.version, description=app.description, routes=app.routes,
                       tags=app.openapi_tags, contact=app.contact, license_info=app.license_info)
    spec["components"]["securitySchemes"] = {
        "ApiKeyAuth": {"type": "apiKey", "in": "header", "name": "X-API-Key"},
        "RapidApiProxySecret": {"type": "apiKey", "in": "header", "name": "X-RapidAPI-Proxy-Secret"},
    }
    for path, ops in spec["paths"].items():
        if path != "/health":
            for op in ops.values():
                op["security"] = [{"ApiKeyAuth": []}, {"RapidApiProxySecret": []}]
    app.openapi_schema = spec
    return spec


app.openapi = custom_openapi  # type: ignore[method-assign]


@app.middleware("http")
async def timing_header(request: Request, call_next):
    t0 = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Response-Time-ms"] = f"{(time.perf_counter() - t0) * 1000:.2f}"
    return response


def _db_or_503() -> KybService:
    if not service.available:
        raise HTTPException(status_code=503, detail="database not loaded; run ./control-app ingest --sample")
    return service


# ----------------------------------------------------------------------------- schemas
class NotFound(BaseModel):
    detail: Literal["not_found"] = "not_found"
    country: Country
    tax_id: str
    tax_id_formatted: str
    tax_id_valid_checksum: bool


class InvalidTaxId(BaseModel):
    detail: Literal["invalid_tax_id"] = "invalid_tax_id"
    country: str
    tax_id: str
    reason: str


class BatchItem(BaseModel):
    country: str = Field(min_length=2, max_length=2, description="BR | CO | MX | CL (others are reported per item as invalid)")
    tax_id: str = Field(min_length=1, max_length=32, examples=["00.000.000/0001-91"])


class BatchRequest(BaseModel):
    items: list[BatchItem] = Field(min_length=1, max_length=MAX_BATCH)


class BatchMiss(BaseModel):
    country: str
    tax_id: str
    tax_id_formatted: str | None = None
    tax_id_valid_checksum: bool | None = None
    reason: str | None = None


class BatchResponse(BaseModel):
    found: list[LatAmCompanyRecord]
    not_found: list[BatchMiss]
    invalid: list[BatchMiss]


class SearchResponse(BaseModel):
    count: int
    results: list[LatAmCompanyRecord]


# ----------------------------------------------------------------------------- routes
@app.get("/health", tags=["meta"], summary="Service health, loaded countries and data freshness")
def health() -> JSONResponse:
    if not service.available:
        return JSONResponse({"status": "degraded", "db": "missing", "countries": {}}, status_code=503)
    st = service.stats()
    return JSONResponse({
        "status": "ok", "version": __version__, "db": "ok",
        "countries": {c: {"companies": v["companies"], "data_as_of": str(v["data_as_of"])} for c, v in st["countries"].items()},
    })


@app.get("/v1/stats", tags=["meta"], dependencies=[Auth], summary="Companies per country, risk distribution, last ingestion")
def stats() -> dict:
    return _db_or_503().stats()


@app.get(
    "/v1/company/{country}/{tax_id:path}",
    tags=["lookup"],
    dependencies=[Auth],
    response_model=LatAmCompanyRecord,
    responses={400: {"model": InvalidTaxId}, 404: {"model": NotFound}},
    summary="Look up one legal entity by tax id (CNPJ / NIT / RFC / RUT)",
)
def company(
    country: Annotated[Country, Path(description="ISO country code")],
    tax_id: Annotated[str, Path(description="Tax id, formatted or not. CO accepts the NIT with or without check digit.",
                                examples=["00.000.000/0001-91", "800006583-1", "AAA120730823", "50.009.350-1"])],
):
    res = _db_or_503().lookup(country, tax_id)
    if res.status == "invalid":
        return JSONResponse(InvalidTaxId(country=country, tax_id=res.tax_id, reason=res.reason or "").model_dump(), status_code=400)
    if res.status == "not_found":
        return JSONResponse(NotFound(country=country, tax_id=res.tax_id, tax_id_formatted=res.tax_id_formatted,
                                     tax_id_valid_checksum=res.tax_id_valid_checksum).model_dump(), status_code=404)
    return res.record


@app.post("/v1/batch", tags=["lookup"], dependencies=[Auth], response_model=BatchResponse,
          summary=f"Up to {MAX_BATCH} lookups in one call")
def batch(req: BatchRequest) -> dict:
    return _db_or_503().batch([i.model_dump() for i in req.items])


@app.get("/v1/search", tags=["search"], dependencies=[Auth], response_model=SearchResponse, summary="Filtered company search")
def search(
    country: Country | None = None,
    q: Annotated[str | None, Query(min_length=2, max_length=100, description="Name / trade name contains, or exact tax id")] = None,
    industry: Annotated[str | None, Query(max_length=60, description="Industry code prefix or description contains")] = None,
    risk: Literal["LOW", "MEDIUM", "HIGH"] | None = None,
    status: Literal["ACTIVE", "INACTIVE", "SUSPENDED", "DISSOLVED", "UNKNOWN"] | None = None,
    limit: Annotated[int, Query(ge=1, le=MAX_SEARCH)] = 20,
) -> dict:
    try:
        results = _db_or_503().search(country=country, q=q, industry=industry, risk=risk, status=status, limit=limit)
    except InvalidInput as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"count": len(results), "results": results}
