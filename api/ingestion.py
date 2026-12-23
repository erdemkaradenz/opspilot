# api/ingestion.py
from typing import Annotated

from aiokafka import AIOKafkaProducer
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse

from core.auth import WRITE_ROLES, AuthUser, require_roles
from core.observability import build_kafka_headers
from core.rate_limit import enforce_rate_limit
from schemas.telemetry import TelemetryEvent

router = APIRouter()
kafka_producer: AIOKafkaProducer | None = None

RATE_LIMIT_MAX_REQUESTS = 5
RATE_LIMIT_WINDOW_SECONDS = 10


async def get_kafka_producer() -> AIOKafkaProducer:
    if kafka_producer is None:
        raise HTTPException(
            status_code=503,
            detail="Messaging service unavailable",
        )
    return kafka_producer


@router.post("/telemetry/events", status_code=202)
async def ingest_telemetry(
    request: Request,
    event: TelemetryEvent,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    producer: Annotated[AIOKafkaProducer, Depends(get_kafka_producer)],
):
    """
    Telemetri olayını doğrular; kimlik doğrulama sonrası kiracı bazlı (org_id)
    hız sınırı uygular ve trace header'larıyla Kafka'ya yazar.
    """
    if event.tenant_id != user.org_id:
        raise HTTPException(
            status_code=403,
            detail="Event tenant_id oturumdaki kiracı ile eşleşmiyor.",
        )

    await enforce_rate_limit(
        request,
        f"rate_limit:telemetry:tenant:{user.org_id}",
        max_requests=RATE_LIMIT_MAX_REQUESTS,
        window_seconds=RATE_LIMIT_WINDOW_SECONDS,
    )

    message = event.model_dump_json().encode("utf-8")
    await producer.send_and_wait(
        "telemetry_events", value=message, headers=build_kafka_headers(message)
    )

    return JSONResponse(
        status_code=202,
        content={
            "status": "Accepted",
            "message": "Event queued for processing",
            "fingerprint": event.fingerprint,
        },
    )
