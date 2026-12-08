# latam-kyb

[![Glama MCP server](https://glama.ai/mcp/servers/alvar0o0/latam-kyb/badges/score.svg)](https://glama.ai/mcp/servers/alvar0o0/latam-kyb)

Deterministic, **Zero-LLM** Know-Your-Business (KYB) and tax-risk engine for Latin American **legal entities** across **Brazil** (Receita Federal CNPJ), **Colombia** (RUES), **Mexico** (SAT Art. 69-B), and **Chile** (SII).

Ships four interfaces over a single local DuckDB store and Pydantic v2 contract (`LatAmCompanyRecord`):
- **MCP Server (`stdio`, JSON-RPC 2.0)** — 3 read-only tools for AI agents (`lookup_latam_company`, `batch_lookup_latam_companies`, `search_latam_companies`)
- **FastAPI REST API** — OpenAPI 3.1, fail-closed auth (`X-API-Key` / `X-RapidAPI-Proxy-Secret`), atomic blue/green DB swap reload
- **CLI (`./control-app`)** — ingestion, contract/privacy diagnostics (`doctor`), demo, and HTTP benchmarks
- **Apify Actor (`apify/`)** — `PAY_PER_EVENT` wrapper (Free Beta `$0.00`)

---

## Dataset Scope & Coverage Disclosure

| Country | Official Source | Current `--sample` Rows | Scope & Notes |
| :--- | :--- | ---: | :--- |
| **MX** | SAT Art. 69-B (*Listado completo*) | **10,884** | **100% complete** official EFOS ghost-company blacklist (`DEFINITIVO`, `PRESUNTO`, `DESVIRTUADO`, `SENTENCIA FAVORABLE`; `data_as_of: 2025-12-31`). **Tax-risk screening only — NOT a general registry of clean Mexican companies.** |
| **BR** | Receita Federal Dados Abertos CNPJ | **22,725** | Verified government sample (`data_as_of: 2026-11-14`). |
| **CO** | RUES / Confecámaras (`datos.gov.co`) | **9,875** | Verified government sample (`data_as_of: 2026-11-06`). |
| **CL** | SII *Nómina de Personas Jurídicas* | **49,999** | Verified government sample (`data_as_of: 2026-08-05`). |
| **Total** | | **93,483** | Default `--sample` mode (~94 MB download, ~35 s cold ingest) validates schema, checksums, latency, and privacy invariants locally. |

- **Brazil 2026 Alphanumeric CNPJ:** Live since **July 31, 2026** (IN RFB 2.229/2024). Natively validated in `src/kyb/validators.py` using mod-11 over `ord - 48` (verified against `12.ABC.345/01DE-35`), while current `2026-11` sample shards contain numeric CNPJs.
- **Chile Law 21.719:** Privacy firewall implemented ahead of the **October 15, 2027** enforcement deadline (postponed by **Law 21.855**, published November 23, 2026).
- **Full-registry mode (`--full`):** Experimental (Brazil's ~60M-row multi-shard join refactor is still in progress); use `--sample` for local evaluation.

---

## Quickstart

Requires Python >= 3.12 and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync                                  # install dependencies into .venv
./control-app ingest --sample            # download official government snapshots (~94 MB, ~35 s)
./control-app doctor                     # verify Python, contracts, Zero-LLM audit, DB, and 9 privacy invariants
./control-app demo                       # inspect 4 real entities + redacted MEI example + lookup latency
./control-app test                       # run full pytest suite
```

---

## MCP Server (`stdio`, JSON-RPC 2.0)

Pure-Python newline-delimited JSON-RPC 2.0 server (`src/kyb/mcp_server.py`) supporting MCP protocol versions `2025-06-18`, `2025-03-26`, and `2024-11-05`. Enforces strict JSON-RPC type validation (`-32600` for invalid requests/batches, `-32602` for invalid params or tool argument types).

### Exposed Tools (Read-Only, Idempotent, Zero-LLM)

| Tool | Description |
| :--- | :--- |
| `lookup_latam_company(country, tax_id)` | Single legal-entity lookup (`found` / `not_found` / `invalid`) with checksum validation and official provenance (`source_url`, `data_as_of`, `ingested_at`). |
| `batch_lookup_latam_companies(items)` | Batch lookup up to `100` `{country, tax_id}` items, grouped into `found`, `not_found`, and `invalid`. |
| `search_latam_companies(country, query, risk_score?, limit?)` | Name/trade-name search (or exact tax ID) filtered by country and optional `risk_score` (`LOW`, `MEDIUM`, `HIGH`). |

### Claude Desktop / MCP Client Config

```json
{
  "mcpServers": {
    "latam-kyb": {
      "command": "uv",
      "args": ["--directory", "/path/to/latam-kyb", "run", "python", "-m", "kyb.mcp_server"]
    }
  }
}
```

---

## Privacy Firewall (LGPD + Chile Law 21.719)

Privacy controls run at ingestion (`privacy.enforce()` + `assert_clean()`), at query/response serialization (`assert_record_clean()`), and as a post-load audit in `./control-app doctor`:

- **Natural-person exclusion across all 4 countries:**
  - **BR:** blocks `natureza 4xxx` (*Pessoas Físicas*) and non-CNPJ tax IDs.
  - **CO:** blocks `PERSONA NATURAL`, non-`NIT` IDs, and excludes personal/legal-representative columns (`CO_FORBIDDEN_COLUMNS`) at query/contract time.
  - **MX:** blocks 13-char individual RFCs (retains 12-char *personas morales* only).
  - **CL:** blocks `RUT < 50,000,000`, subtypes `311`–`315` (*Sin Personalidad Jurídica*), and estate entities (*Sucesiones* / *Herederos*).
- **Single-owner address redaction (`corporate_address = null`, `privacy_redacted = true`):**
  - **BR:** `natureza` codes `2135` (Empresário Individual / MEI), `2305` (EIRELI Empresária), `2313` (EIRELI Simples), and `2321` (Sociedade Unipessoal de Advocacia), plus `opcao_mei = S` and malformed `natureza` codes.
  - **CL:** SII subtypes `212` / `820` AND `EIRL` / `Empresa Individual` legal-name patterns across all subtypes.
- **CPF & email scrubbing:** Masks embedded 11-digit CPFs in BR text fields (`***.***.***-**`, matching `{0,5}` non-alphanumeric separator parity between digits) and verifies zero remaining valid CPFs using an independent scalar checksum post-condition (`contains_valid_cpf`).
- **9 automated `privacy_audit` DB invariants** checked by `./control-app doctor` (all must equal `0`):
  `cl_rut_below_50M`, `mx_rfc_not_moral`, `br_individual_with_address`, `br_individual_not_flagged`, `br_pessoa_fisica_natureza_4xxx`, `cl_single_owner_with_address`, `cl_single_owner_not_flagged`, `emails_in_text`, `br_checksum_valid_cpf_in_text`.

---

## REST API & Fail-Closed Auth

Start locally:

```bash
KYB_ALLOW_UNAUTHENTICATED=1 ./control-app serve --port 8000
```

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Public health check, loaded countries, counts, and `data_as_of` (cached per DuckDB file generation). |
| `GET` | `/v1/stats` | Entity counts per country, risk distribution, and latest ingestion runs. |
| `GET` | `/v1/company/{country}/{tax_id}` | Single lookup with normalization (`400` on invalid syntax, `404` with `tax_id_valid_checksum` on miss). |
| `POST` | `/v1/batch` | Up to `100` `{country, tax_id}` lookups (`found`, `not_found`, `invalid`). |
| `GET` | `/v1/search` | Search by `country`, `q`, `industry`, `risk` (`LOW\|MEDIUM\|HIGH`), `status`, `limit` (<= `100`). |

**Authentication (fail-closed by default):** `/health` is public. All `/v1/*` routes return **HTTP 503** unless at least one auth mode is configured:

| Environment Variable | Behavior |
| :--- | :--- |
| `KYB_API_KEYS=k1,k2` | Requires `X-API-Key` header (constant-time comparison). |
| `RAPIDAPI_PROXY_SECRET=...` | Requires `X-RapidAPI-Proxy-Secret` header (constant-time comparison). |
| `KYB_ALLOW_UNAUTHENTICATED=1` | Explicit local-dev opt-in allowing unauthenticated `/v1/*` access. |

---

## Apify Actor (Free Beta `$0.00`)

The Apify `PAY_PER_EVENT` Actor lives in [`apify/`](apify/) (`apify/.actor/actor.json`, `apify/.actor/pay_per_event.json`, `apify/main.py`). During the public beta, both `actor-start` and `company-lookup` are priced at **`$0.00`** (and `not_found` / `invalid` lookups never trigger `company-lookup` events).

Local dry-run without an Apify token:

```bash
.venv/bin/python apify/main.py --dry-run --input /tmp/input.json --storage /tmp/apify-storage
```

---

## Architecture & Verified Metrics

```text
connectors/ (BR, CO, MX, CL) ─► contracts.py (schema drift) ─► privacy.enforce() ─► db.py (DuckDB, atomic swap)
         ▲ fetch.py: retries + backoff, cache, 150 MB sample budget,               │
           bounded streaming of remote ZIPs                          service.py ◄──┘
                                                                      ├─ api.py (FastAPI / OpenAPI 3.1)
                                                                      ├─ mcp_server.py (stdio JSON-RPC 2.0)
                                                                      └─ apify/main.py (PAY_PER_EVENT)
```

- **Tests:** `253` tests (`./control-app test` — `248` run offline against DuckDB + synthetic fixtures, plus `5` raw-cache tests enabled after `./control-app ingest --sample`; includes Hypothesis property-based tests, real-data privacy audit invariants, strict MCP JSON-RPC type checks, and Apify dry-run accounting).
- **Local HTTP latency** (measured via `./control-app benchmark`, 200 lookups across BR/CO/MX/CL): sub-10ms single-lookup p95 (~6.5 ms p50 / ~7.4 ms p95; ~25.7 ms batch-50 p95).
- **Zero-LLM at runtime:** Verified by `audit.zero_llm_audit()` in `./control-app doctor`.

---

## License

- **Code:** GNU Affero General Public License v3.0 ([`LICENSE`](LICENSE)).
- **Data:** Official government open-data registries (Receita Federal, Confecámaras/RUES, SAT México, SII Chile). Every returned record includes `provenance` (`source_name`, `source_url`, `data_as_of`, `ingested_at`).
