# api/organizations.py
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.auth import (
    ADMIN_ROLES,
    VALID_ROLES,
    AuthUser,
    get_current_user,
    hash_password_async,
    require_roles,
)
from db.session import get_db
from models import Organization, User
from schemas.organization import OrganizationCreate, OrganizationResponse

router = APIRouter(tags=["organizations"])


class OrgUserCreate(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=8, max_length=128)
    role: str = Field(default="Engineer")


class OrgUserResponse(BaseModel):
    id: uuid.UUID
    org_id: uuid.UUID
    email: str
    role: str


@router.post("/organizations", status_code=201, response_model=OrganizationResponse)
async def create_organization(
    payload: OrganizationCreate,
    _user: Annotated[AuthUser, Depends(require_roles(*ADMIN_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Yeni bir organizasyon oluşturur (plan sunucu tarafında 'free' sabitlenir)."""
    new_org = Organization(name=payload.name, plan="free")
    db.add(new_org)
    await db.commit()
    await db.refresh(new_org)
    return new_org


@router.get("/organizations", response_model=list[OrganizationResponse])
async def list_organizations(
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Yalnızca oturumdaki kullanıcının kendi organizasyonunu döndürür (tenant enumeration engeli)."""
    stmt = select(Organization).where(Organization.id == user.org_id)
    result = await db.execute(stmt)
    return result.scalars().all()


@router.post("/organizations/users", status_code=201, response_model=OrgUserResponse)
async def create_org_user(
    payload: OrgUserCreate,
    user: Annotated[AuthUser, Depends(require_roles(*ADMIN_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Oturumdaki kiracı içine rol hiyerarşisini koruyarak yeni kullanıcı ekler."""
    if payload.role not in VALID_ROLES:
        raise HTTPException(
            status_code=400,
            detail=f"Geçersiz rol. İzin verilenler: {', '.join(sorted(VALID_ROLES))}",
        )
    if payload.role == "Owner" and user.role != "Owner":
        raise HTTPException(
            status_code=403,
            detail="Yalnızca Owner rolü yeni Owner kullanıcısı oluşturabilir.",
        )

    pw_hash = await hash_password_async(payload.password)
    new_user = User(
        org_id=user.org_id,
        email=payload.email.strip().lower(),
        password_hash=pw_hash,
        role=payload.role,
    )
    db.add(new_user)
    try:
        await db.commit()
        await db.refresh(new_user)
    except IntegrityError as e:
        await db.rollback()
        raise HTTPException(
            status_code=409, detail="Bu e-posta adresi bu organizasyonda zaten kayıtlı."
        ) from e

    return OrgUserResponse(
        id=new_user.id,
        org_id=new_user.org_id,
        email=new_user.email,
        role=new_user.role,
    )
