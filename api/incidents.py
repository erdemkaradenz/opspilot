# api/incidents.py
import uuid
from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from core.auth import WRITE_ROLES, AuthUser, get_current_user, require_roles
from db.session import get_db
from models import Incident, IncidentEvidence, Service
from schemas.incident import (
    ALLOWED_STATUS_TRANSITIONS,
    EvidenceResponse,
    IncidentCreate,
    IncidentDetailResponse,
    IncidentResponse,
    IncidentSeverity,
    IncidentStatusUpdate,
)

router = APIRouter(tags=["incidents"])


@router.post("/incidents", status_code=201)
async def create_manual_incident(
    payload: IncidentCreate,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """
    Oturumdaki kiracı için olay (Incident) ve kanıtlarını tek transaction'da oluşturur.
    org_id body'den değil, doğrulanmış JWT token'ından alınır.
    """
    if payload.service_id is not None:
        service = await db.get(Service, payload.service_id)
        if not service or service.org_id != user.org_id:
            raise HTTPException(
                status_code=404, detail="Belirtilen servis bulunamadı veya yetkiniz yok."
            )

    new_incident = Incident(
        fingerprint=payload.fingerprint,
        severity=payload.severity,
        service_id=payload.service_id,
        org_id=user.org_id,
    )
    db.add(new_incident)

    try:
        await db.flush()

        for ev in payload.evidences:
            db.add(
                IncidentEvidence(
                    incident_id=new_incident.id,
                    org_id=user.org_id,
                    source_type=ev.source_type,
                    content=ev.content,
                )
            )

        await db.commit()
        await db.refresh(new_incident)

        return {
            "status": "success",
            "message": "Incident and evidences manually created",
            "incident_id": str(new_incident.id),
            "severity": payload.severity,
            "evidence_count": len(payload.evidences),
        }

    except IntegrityError as e:
        await db.rollback()
        raise HTTPException(
            status_code=409,
            detail="Bu fingerprint için zaten açık (open) bir incident mevcut.",
        ) from e
    except SQLAlchemyError as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail="Database transaction failed"
        ) from e


@router.get("/incidents", response_model=list[IncidentResponse])
async def list_incidents(
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
    status: str | None = None,
    severity: IncidentSeverity | None = None,
    service_id: uuid.UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    """Kiracıya ait olayları filtreli ve sayfalı olarak listeler."""
    stmt = select(Incident).where(Incident.org_id == user.org_id)
    if status is not None:
        stmt = stmt.where(Incident.status == status)
    if severity is not None:
        stmt = stmt.where(Incident.severity == severity)
    if service_id is not None:
        stmt = stmt.where(Incident.service_id == service_id)

    stmt = stmt.order_by(Incident.started_at.desc()).limit(limit).offset(offset)
    result = await db.execute(stmt)
    return result.scalars().all()


@router.get("/incidents/{incident_id}", response_model=IncidentDetailResponse)
async def get_incident_detail(
    incident_id: uuid.UUID,
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
    evidence_limit: Annotated[int, Query(ge=1, le=200)] = 50,
    evidence_offset: Annotated[int, Query(ge=0)] = 0,
):
    """Tek bir olayın detayını, sayfalı kanıtlarını ve varsa AI RCA özetini döndürür."""
    incident = await db.get(Incident, incident_id)
    if not incident or incident.org_id != user.org_id:
        raise HTTPException(
            status_code=404, detail="Incident bulunamadı veya yetkiniz yok."
        )

    ev_stmt = (
        select(IncidentEvidence)
        .where(
            IncidentEvidence.incident_id == incident_id,
            IncidentEvidence.org_id == user.org_id,
        )
        .limit(evidence_limit)
        .offset(evidence_offset)
    )
    evidences = (await db.execute(ev_stmt)).scalars().all()

    return IncidentDetailResponse(
        id=incident.id,
        org_id=incident.org_id,
        service_id=incident.service_id,
        fingerprint=incident.fingerprint,
        severity=incident.severity,
        status=incident.status,
        started_at=incident.started_at,
        resolved_at=incident.resolved_at,
        ai_rca_summary=incident.ai_rca_summary,
        evidences=[EvidenceResponse.model_validate(ev) for ev in evidences],
    )


@router.patch("/incidents/{incident_id}", response_model=IncidentResponse)
async def update_incident_status(
    incident_id: uuid.UUID,
    payload: IncidentStatusUpdate,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Olay yaşam döngüsü geçişini doğrular (open -> investigating -> mitigated -> resolved -> closed)."""
    incident = await db.get(Incident, incident_id)
    if not incident or incident.org_id != user.org_id:
        raise HTTPException(
            status_code=404, detail="Incident bulunamadı veya yetkiniz yok."
        )

    target_status = payload.status.value
    if incident.status == target_status:
        return incident

    allowed = ALLOWED_STATUS_TRANSITIONS.get(incident.status, frozenset())
    if target_status not in allowed:
        raise HTTPException(
            status_code=400,
            detail=f"Geçersiz durum geçişi: '{incident.status}' -> '{target_status}'",
        )

    incident.status = target_status
    if target_status in {"resolved", "closed"} and incident.resolved_at is None:
        # DB kolonu naive TIMESTAMP; UTC naive yazılır
        incident.resolved_at = datetime.now(timezone.utc).replace(tzinfo=None)

    await db.commit()
    await db.refresh(incident)
    return incident
