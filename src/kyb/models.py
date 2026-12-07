"""Canonical unified schema shared by every country connector, the API, Apify and MCP."""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Country(StrEnum):
    BR = "BR"
    CO = "CO"
    MX = "MX"
    CL = "CL"


class CompanyStatus(StrEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"
    SUSPENDED = "SUSPENDED"
    DISSOLVED = "DISSOLVED"
    UNKNOWN = "UNKNOWN"


class Severity(StrEnum):
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    INFO = "INFO"


class RiskScore(StrEnum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class TaxRiskFlag(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: str = Field(pattern=r"^(BR|CO|MX|CL)_[A-Z0-9_]+$")
    severity: Severity
    description: str
    source_date: date | None = None


class DataProvenance(BaseModel):
    source_name: str
    source_url: str
    data_as_of: date
    ingested_at: datetime


class LatAmCompanyRecord(BaseModel):
    """`LatAmCompanyRecord` — one legal entity (persona jurídica) from an official registry."""

    model_config = ConfigDict(use_enum_values=True)

    country: Country
    tax_id: str = Field(pattern=r"^[0-9A-ZÑ&]+$")
    tax_id_formatted: str
    tax_id_valid_checksum: bool
    entity_type: Literal["LEGAL_ENTITY"] = "LEGAL_ENTITY"
    legal_name: str = Field(min_length=1)
    trade_name: str | None = None
    status: CompanyStatus = CompanyStatus.UNKNOWN
    status_raw: str = ""
    incorporation_date: date | None = None
    industry_code: str | None = None
    industry_description: str | None = None
    city: str | None = None
    state_region: str | None = None
    corporate_address: str | None = None
    tax_risk_flags: list[TaxRiskFlag] = Field(default_factory=list)
    risk_score: RiskScore = RiskScore.LOW
    privacy_redacted: bool = False
    provenance: DataProvenance


_SEVERITY_TO_SCORE = {
    Severity.HIGH: RiskScore.HIGH,
    Severity.MEDIUM: RiskScore.MEDIUM,
}


def compute_risk_score(flags: list[TaxRiskFlag]) -> RiskScore:
    """Deterministic: worst flag severity wins (HIGH > MEDIUM > LOW/INFO)."""
    severities = {Severity(f.severity) for f in flags}
    for sev in (Severity.HIGH, Severity.MEDIUM):
        if sev in severities:
            return _SEVERITY_TO_SCORE[sev]
    return RiskScore.LOW
