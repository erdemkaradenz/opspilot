# api/analysis.py
import uuid
from typing import Annotated

from aiokafka import AIOKafkaProducer
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from api.ingestion import get_kafka_producer
from core.auth import WRITE_ROLES, AuthUser, require_roles
from core.observability import build_kafka_headers
from core.rate_limit import enforce_rate_limit
from db.session import get_db
from models import Incident, IncidentEvidence
from schemas.events import EventEnvelope, RCARequestedPayload

router = APIRouter()

ANALYZE_MAX_PER_TENANT_WINDOW = 10
ANALYZE_TENANT_WINDOW_SECONDS = 60
ANALYZE_INCIDENT_COOLDOWN_SECONDS = 30


@router.post("/incidents/{incident_id}/analyze", status_code=202)
async def trigger_ai_analysis(
    request: Request,
    incident_id: uuid.UUID,
    producer: Annotated[AIOKafkaProducer, Depends(get_kafka_producer)],
    db: Annotated[AsyncSession, Depends(get_db)],
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    force: bool = False,
):
    """
    AI analizini başlatır ve HTTP isteğini bloklamadan anında 202 Accepted döner.

    - Kiracı bazlı kota ve incident bazlı in-flight/cooldown koruması uygular.
    - Incident DB'de yoksa veya başka kiracıya aitse 404 döner.
    - Evidence yoksa 400, zaten analiz edilmişse (force=false) 409 döner.
    """
    # 0. Ortak Gemini kotasını ve kuyruğu korumak için kiracı bazlı rate limit
    await enforce_rate_limit(
        request,
        f"rate_limit:analyze:tenant:{user.org_id}",
        max_requests=ANALYZE_MAX_PER_TENANT_WINDOW,
        window_seconds=ANALYZE_TENANT_WINDOW_SECONDS,
        detail="AI analysis tenant quota exceeded. Please retry later.",
    )

    # 1. Incident var mı ve BU KİRACIYA (Tenant) mı ait?
    incident = await db.get(Incident, incident_id)
    if not incident or incident.org_id != user.org_id:
        raise HTTPException(
            status_code=404, detail="Incident bulunamadı veya yetkiniz yok."
        )

    # 2. Evidence var mı kontrol et
    evidence_count = await db.scalar(
        select(func.count())
        .select_from(IncidentEvidence)
        .where(IncidentEvidence.incident_id == incident_id)
    )

    if evidence_count == 0:
        raise HTTPException(
            status_code=400,
            detail="Bu incident için henüz log veya metrik kanıtı yok. AI analizi yapılamaz.",
        )

    # 3. Zaten analiz edilmiş mi kontrol et
    if incident.ai_rca_summary and not force:
        raise HTTPException(
            status_code=409,
            detail="Bu incident zaten analiz edilmiş. "
            "Tekrar analiz etmek için force=true parametresini kullanın.",
        )

    # 4. Aynı incident için eşzamanlı veya art arda force=true spam'ini kilitle
    await enforce_rate_limit(
        request,
        f"rate_limit:analyze:incident:{incident_id}",
        max_requests=1,
        window_seconds=ANALYZE_INCIDENT_COOLDOWN_SECONDS,
        detail="Bu incident için AI analizi zaten devam ediyor veya bekleme süresinde.",
    )

    job_id = str(uuid.uuid4())
    correlation_id = str(uuid.uuid4())

    payload = RCARequestedPayload(
        incident_id=incident_id,
        job_id=job_id,
        force_reanalyze=force,
    )

    envelope = EventEnvelope[RCARequestedPayload](
        event_type="RCARequested",
        tenant_id=user.org_id,
        correlation_id=correlation_id,
        payload=payload,
    )

    raw_message = envelope.model_dump_json().encode("utf-8")
    await producer.send_and_wait(
        "ai_analysis_tasks",
        value=raw_message,
        headers=build_kafka_headers(raw_message),
    )

    return JSONResponse(
        status_code=202,
        content={
            "status": "Accepted",
            "message": "AI analysis started in the background.",
            "job_id": job_id,
            "correlation_id": correlation_id,
        },
    )
