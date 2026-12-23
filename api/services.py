# api/services.py
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.auth import WRITE_ROLES, AuthUser, get_current_user, require_roles
from db.session import get_db
from models import Service

router = APIRouter(prefix="/services", tags=["services"])


class ServiceCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    environment: str = Field(..., min_length=1, max_length=50)
    owner: str = Field(..., min_length=1, max_length=255)


class ServiceResponse(BaseModel):
    id: uuid.UUID
    org_id: uuid.UUID
    name: str
    environment: str
    owner: str

    model_config = ConfigDict(from_attributes=True)


@router.get("", response_model=list[ServiceResponse])
async def list_services(
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    """Yalnızca oturumdaki kiracıya ait servisleri sayfalı olarak listeler."""
    stmt = (
        select(Service)
        .where(Service.org_id == user.org_id)
        .order_by(Service.name)
        .limit(limit)
        .offset(offset)
    )
    result = await db.execute(stmt)
    return result.scalars().all()


@router.post("", status_code=201, response_model=ServiceResponse)
async def create_service(
    payload: ServiceCreate,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Oturumdaki kiracı altında yeni servis kaydeder."""
    service = Service(
        org_id=user.org_id,
        name=payload.name,
        environment=payload.environment,
        owner=payload.owner,
    )
    db.add(service)
    await db.commit()
    await db.refresh(service)
    return service
