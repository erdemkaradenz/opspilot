# schemas/telemetry.py
import json
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_TELEMETRY_PAYLOAD_BYTES = 32_768


class TelemetryEvent(BaseModel):
    tenant_id: UUID = Field(
        ..., description="Müşterinin (Organizasyon) benzersiz kimliği"
    )
    service_id: UUID = Field(..., description="Hatanın fırlatıldığı servisin kimliği")
    type: str = Field(
        ..., min_length=1, max_length=100, description="Olayın tipi, örn: ERROR, METRIC, ANOMALY"
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Olayın gerçekleşme zamanı",
    )
    fingerprint: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Olayı tekilleştirmek için benzersiz parmak izi (örn: redis_timeout_v1)",
    )
    payload: dict[str, Any] = Field(..., description="Logun veya metriğin asıl içeriği")

    @field_validator("type", "fingerprint")
    @classmethod
    def _reject_nul_strings(cls, v: str) -> str:
        if "\x00" in v:
            raise ValueError("NUL karakteri izin verilmez.")
        return v

    @field_validator("payload")
    @classmethod
    def _check_payload_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(v, ensure_ascii=False).encode("utf-8")
        if b"\x00" in encoded or b"\\u0000" in encoded:
            raise ValueError("Payload içinde NUL karakteri izin verilmez.")
        if len(encoded) > MAX_TELEMETRY_PAYLOAD_BYTES:
            raise ValueError(
                f"Telemetry payload en fazla {MAX_TELEMETRY_PAYLOAD_BYTES} bayt olabilir."
            )
        return v

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "tenant_id": "123e4567-e89b-12d3-a456-426614174000",
                "service_id": "123e4567-e89b-12d3-a456-426614174001",
                "type": "ERROR",
                "fingerprint": "db_connection_failed",
                "payload": {"error": "Connection refused", "port": 5432},
            }
        }
    )
