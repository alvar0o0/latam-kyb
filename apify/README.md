# LatAm KYB & Tax-Risk Lookup [Beta: 100% MX 69-B + Sample]

Deterministic, Zero-LLM KYB and tax-risk lookups across four official Latin American government sources unified into a single JSON schema (`LatAmCompanyRecord`), with per-record provenance (`source_url`, `data_as_of`, `ingested_at`) and automated checksum validation.

## Current Beta Coverage (Read Before Running)

- **Mexico (SAT Art. 69-B — 100% Complete):** All **10,884** legal entities from SAT's official EFOS ghost-company blacklist (`DEFINITIVO`, `PRESUNTO`, `DESVIRTUADO`, `SENTENCIA FAVORABLE`; `data_as_of: 2025-12-31`). *Note: tax-risk screening list only — this is NOT a general registry of clean Mexican companies.*
- **Brazil (Receita Federal CNPJ — Verified Sample):** **22,725** legal entities (`data_as_of: 2026-11-14`) + native **2026 Alphanumeric CNPJ** checksum validation (live since July 31, 2026 under IN RFB 2.229/2024; current sample shards contain numeric CNPJs).
- **Colombia (RUES / Confecámaras — Verified Sample):** **9,875** legal entities (`data_as_of: 2026-11-06`) with DIAN NIT check-digit validation.
- **Chile (SII Nómina PJ — Verified Sample):** **49,999** legal entities (`data_as_of: 2026-08-05`) with RUT check-digit validation.

> **Why is this Beta free (`$0.00` events)?** BR, CO, and CL currently run on verified `--sample` government snapshots (**93,483** total legal entities including 100% of MX SAT 69-B) while we validate schema demand and full-registry hosting. Paid pay-per-event pricing (`$0.0025` per found entity) will only be introduced if full ~64M-entity coverage goes live.

## Built-in Privacy Firewall (LGPD + Chile Law 21.719)

- **Zero natural persons** stored or returned across all 4 countries (blocks BR `natureza 4xxx`, CO `PERSONA NATURAL`, MX 13-char individual RFCs, and CL non-legal entities / `RUT < 50M` / estates).
- **Brazil single-owner redaction (LGPD):** Home addresses are redacted (`corporate_address: null`, `privacy_redacted: true`) for `natureza` codes **`2135`** (Empresário Individual / MEI), **`2305`** (EIRELI Empresária), **`2313`** (EIRELI Simples), and **`2321`** (Sociedade Unipessoal de Advocacia), and personal CPFs embedded in legal names are masked (`***.***.***-**`) and verified with an independent checksum check.
- **Chile single-owner redaction (Chile Law 21.719):** Home addresses are redacted (`corporate_address: null`, `privacy_redacted: true`) for SII subtypes **`212`** / **`820`** AND for `EIRL` / `Empresa Individual` legal-name patterns across all subtypes, ahead of the **October 15, 2027** enforcement deadline (postponed by **Law 21.855**, published November 23, 2026).
- **No QSA / legal representative PII** ingested or exposed.

## Pricing (14-Day Free Beta)

- `actor-start`: **$0.00** per run
- `company-lookup`: **$0.00** per found legal entity (`not_found` and `invalid` tax IDs never trigger a `company-lookup` event)

## Input Modes

- `lookup`: Check up to 1,000 `{ "country": "BR|CO|MX|CL", "tax_id": "..." }` entries per run (formatted or raw IDs accepted).
- `search`: Filter by `country`, `query` (name or tax ID), optional `riskScore` (`LOW`, `MEDIUM`, `HIGH`), and `maxResults` (1–100).
