# schemas/incident.py
import enum
import json
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_EVIDENCE_CONTENT_BYTES = 32_768
MAX_EVIDENCES_PER_REQUEST = 50


def _reject_nul(value: str) -> str:
    if "\x00" in value:
        raise ValueError("NUL karakteri izin verilmez.")
    return value


def _validate_json_size(value: dict[str, Any]) -> dict[str, Any]:
    encoded = json.dumps(value, ensure_ascii=False).encode("utf-8")
    if b"\x00" in encoded or b"\\u0000" in encoded:
        raise ValueError("JSON içeriğinde NUL karakteri izin verilmez.")
    if len(encoded) > MAX_EVIDENCE_CONTENT_BYTES:
        raise ValueError(
            f"Kanıt içeriği en fazla {MAX_EVIDENCE_CONTENT_BYTES} bayt olabilir."
        )
    return value


class IncidentSeverity(str, enum.Enum):
    SEV_1 = "SEV-1"
    SEV_2 = "SEV-2"
    SEV_3 = "SEV-3"


class IncidentStatus(str, enum.Enum):
    OPEN = "open"
    INVESTIGATING = "investigating"
    MITIGATED = "mitigated"
    RESOLVED = "resolved"
    CLOSED = "closed"


ALLOWED_STATUS_TRANSITIONS: dict[str, frozenset[str]] = {
    "open": frozenset({"investigating", "mitigated", "resolved", "closed"}),
    "investigating": frozenset({"mitigated", "resolved", "closed"}),
    "mitigated": frozenset({"investigating", "resolved", "closed"}),
    "resolved": frozenset({"closed", "investigating"}),
    "closed": frozenset(),
}


class EvidenceCreate(BaseModel):
    source_type: str = Field(
        ..., min_length=1, max_length=100, description="Olayın kaynağı (örn: TELEMETRY)"
    )
    content: dict[str, Any] = Field(..., description="Logun asıl gövdesi")

    model_config = ConfigDict(from_attributes=True)

    @field_validator("source_type")
    @classmethod
    def _check_source_type(cls, v: str) -> str:
        return _reject_nul(v)

    @field_validator("content")
    @classmethod
    def _check_content_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        return _validate_json_size(v)


class EvidenceResponse(BaseModel):
    id: UUID
    incident_id: UUID
    source_type: str
    content: dict[str, Any]

    model_config = ConfigDict(from_attributes=True)


class IncidentCreate(BaseModel):
    fingerprint: str = Field(..., min_length=1, max_length=255)
    severity: IncidentSeverity = Field(default=IncidentSeverity.SEV_3)
    service_id: UUID | None = None
    evidences: list[EvidenceCreate] = Field(
        default_factory=list, max_length=MAX_EVIDENCES_PER_REQUEST
    )

    model_config = ConfigDict(from_attributes=True)

    @field_validator("fingerprint")
    @classmethod
    def _check_fingerprint(cls, v: str) -> str:
        return _reject_nul(v)


class IncidentStatusUpdate(BaseModel):
    status: IncidentStatus


class IncidentResponse(BaseModel):
    id: UUID
    org_id: UUID
    service_id: UUID | None = None
    fingerprint: str
    severity: IncidentSeverity
    status: str
    started_at: datetime
    resolved_at: datetime | None = None
    ai_rca_summary: str | None = None

    model_config = ConfigDict(from_attributes=True)


class IncidentDetailResponse(IncidentResponse):
    evidences: list[EvidenceResponse] = Field(default_factory=list)
