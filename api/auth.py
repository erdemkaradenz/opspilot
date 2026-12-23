# api/auth.py
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.auth import (
    AuthUser,
    create_access_token,
    dummy_password_hash,
    get_current_user,
    hash_password_async,
    verify_password_async,
)
from core.rate_limit import client_ip_from_request, enforce_rate_limit
from db.session import get_db
from models import Organization, User

router = APIRouter(prefix="/auth", tags=["auth"])

AUTH_LOGIN_MAX_PER_MIN = 10
AUTH_REGISTER_MAX_PER_MIN = 5
AUTH_WINDOW_SECONDS = 60


class RegisterRequest(BaseModel):
    org_name: str = Field(..., min_length=1, max_length=255)
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=8, max_length=128)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=1, max_length=128)
    org_id: uuid.UUID | None = None


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    org_id: str
    user_id: str
    role: str


@router.post("/register", status_code=201, response_model=TokenResponse)
async def register_tenant(
    request: Request,
    payload: RegisterRequest,
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Yeni kiracı (her zaman 'free' plan) ve Owner kullanıcısını tek transaction'da oluşturur."""
    ip = client_ip_from_request(request)
    await enforce_rate_limit(
        request,
        f"rate_limit:register:ip:{ip}",
        max_requests=AUTH_REGISTER_MAX_PER_MIN,
        window_seconds=AUTH_WINDOW_SECONDS,
    )

    # Kiracı kapsamlı UNIQUE(org_id, email): başka kiracının kaydı e-posta squatting yapamaz
    org = Organization(name=payload.org_name, plan="free")
    db.add(org)
    try:
        await db.flush()
        pw_hash = await hash_password_async(payload.password)
        user = User(
            org_id=org.id,
            email=payload.email.strip().lower(),
            password_hash=pw_hash,
            role="Owner",
        )
        db.add(user)
        await db.commit()
    except IntegrityError as e:
        await db.rollback()
        raise HTTPException(
            status_code=409, detail="Bu e-posta adresi zaten kayıtlı."
        ) from e

    token = create_access_token(user.id, org.id, user.role, user.email)
    return TokenResponse(
        access_token=token,
        org_id=str(org.id),
        user_id=str(user.id),
        role=user.role,
    )


@router.post("/login", response_model=TokenResponse)
async def login(
    request: Request,
    payload: LoginRequest,
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """E-posta ve şifre doğrulayarak tenant-scoped Bearer JWT üretir."""
    normalized_email = payload.email.strip().lower()
    ip = client_ip_from_request(request)
    await enforce_rate_limit(
        request,
        f"rate_limit:login:ip:{ip}",
        max_requests=AUTH_LOGIN_MAX_PER_MIN,
        window_seconds=AUTH_WINDOW_SECONDS,
    )
    await enforce_rate_limit(
        request,
        f"rate_limit:login:email:{normalized_email}",
        max_requests=AUTH_LOGIN_MAX_PER_MIN,
        window_seconds=AUTH_WINDOW_SECONDS,
    )

    stmt = select(User).where(User.email == normalized_email)
    if payload.org_id is not None:
        stmt = stmt.where(User.org_id == payload.org_id)
    stmt = stmt.limit(20)
    candidates = list((await db.execute(stmt)).scalars().all())

    # Kullanıcı yoksa dahi dummy scrypt koşturarak zamanlama yan kanalını kapat
    if not candidates:
        await verify_password_async(payload.password, dummy_password_hash())
        raise HTTPException(status_code=401, detail="Geçersiz e-posta veya şifre.")

    matched: list[User] = []
    for candidate in candidates:
        if await verify_password_async(payload.password, candidate.password_hash):
            matched.append(candidate)

    if not matched:
        raise HTTPException(status_code=401, detail="Geçersiz e-posta veya şifre.")
    if len(matched) > 1:
        raise HTTPException(
            status_code=409,
            detail="Birden fazla organizasyon eşleşti; lütfen org_id belirterek giriş yapın.",
        )

    user = matched[0]

    token = create_access_token(user.id, user.org_id, user.role, user.email)
    return TokenResponse(
        access_token=token,
        org_id=str(user.org_id),
        user_id=str(user.id),
        role=user.role,
    )


@router.get("/me")
async def get_me(user: Annotated[AuthUser, Depends(get_current_user)]):
    return {
        "user_id": str(user.user_id),
        "org_id": str(user.org_id),
        "role": user.role,
        "email": user.email,
    }
