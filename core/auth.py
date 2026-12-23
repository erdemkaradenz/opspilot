# core/auth.py
import asyncio
import base64
import hashlib
import hmac
import json
import os
import secrets
import time
import uuid
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from database import current_tenant_id

VALID_ROLES = frozenset({"Owner", "Admin", "Engineer", "Viewer"})
WRITE_ROLES = ("Owner", "Admin", "Engineer")
ADMIN_ROLES = ("Owner", "Admin")
MIN_JWT_SECRET_BYTES = 32

_bearer = HTTPBearer(auto_error=False)
_DUMMY_PASSWORD_HASH: str | None = None


@dataclass(frozen=True)
class AuthUser:
    user_id: uuid.UUID
    org_id: uuid.UUID
    role: str
    email: str


def get_jwt_secret() -> bytes:
    """Fail-closed JWT gizli anahtar okuyucusu: yoksa veya 32 bayttan kısaysa reddeder."""
    raw = os.environ.get("JWT_SECRET_KEY", "").strip()
    secret = raw.encode("utf-8")
    if len(secret) < MIN_JWT_SECRET_BYTES:
        raise RuntimeError(
            f"JWT_SECRET_KEY çevre değişkeni tanımlı ve en az {MIN_JWT_SECRET_BYTES} bayt olmalıdır."
        )
    return secret


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode(segment + padding)


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    derived = hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32
    )
    return f"scrypt${_b64url_encode(salt)}${_b64url_encode(derived)}"


def verify_password(password: str, stored: str | None) -> bool:
    if not stored:
        return False
    parts = stored.split("$")
    if len(parts) != 3 or parts[0] != "scrypt":
        return False
    try:
        salt = _b64url_decode(parts[1])
        expected = _b64url_decode(parts[2])
    except Exception:  # noqa: BLE001
        return False
    derived = hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32
    )
    return hmac.compare_digest(derived, expected)


def dummy_password_hash() -> str:
    """Login zamanlama farkını (user enumeration) kapatmak için sahte scrypt doğrulama hedefi."""
    global _DUMMY_PASSWORD_HASH
    if _DUMMY_PASSWORD_HASH is None:
        _DUMMY_PASSWORD_HASH = hash_password("opspilot-dummy-timing-equalizer")
    return _DUMMY_PASSWORD_HASH


async def hash_password_async(password: str) -> str:
    return await asyncio.to_thread(hash_password, password)


async def verify_password_async(password: str, stored: str | None) -> bool:
    return await asyncio.to_thread(verify_password, password, stored)


def create_access_token(
    user_id: uuid.UUID,
    org_id: uuid.UUID,
    role: str,
    email: str,
    expires_in: int = 3600,
) -> str:
    secret = get_jwt_secret()
    header = _b64url_encode(
        json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode()
    )
    payload = _b64url_encode(
        json.dumps(
            {
                "sub": str(user_id),
                "org_id": str(org_id),
                "role": role,
                "email": email,
                "exp": int(time.time()) + expires_in,
            },
            separators=(",", ":"),
        ).encode()
    )
    signing_input = f"{header}.{payload}".encode("ascii")
    sig = _b64url_encode(hmac.new(secret, signing_input, hashlib.sha256).digest())
    return f"{header}.{payload}.{sig}"


def decode_access_token(token: str) -> AuthUser:
    parts = token.split(".")
    if len(parts) != 3:
        raise HTTPException(status_code=401, detail="Invalid token format")

    try:
        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        secret = get_jwt_secret()
        expected_sig = _b64url_encode(
            hmac.new(secret, signing_input, hashlib.sha256).digest()
        )
        if not hmac.compare_digest(parts[2], expected_sig):
            raise HTTPException(status_code=401, detail="Invalid token signature")

        claims = json.loads(_b64url_decode(parts[1]))
        if int(claims.get("exp", 0)) < int(time.time()):
            raise HTTPException(status_code=401, detail="Token expired")
        role = claims["role"]
        if role not in VALID_ROLES:
            raise HTTPException(status_code=401, detail="Invalid role claim")
        return AuthUser(
            user_id=uuid.UUID(claims["sub"]),
            org_id=uuid.UUID(claims["org_id"]),
            role=role,
            email=claims["email"],
        )
    except HTTPException:
        raise
    except RuntimeError:
        raise
    except Exception as e:
        raise HTTPException(status_code=401, detail="Malformed token claims") from e


async def get_current_user(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
):
    """Bearer JWT doğrular ve tüm istek boyunca current_tenant_id ContextVar'ını bağlar."""
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(status_code=401, detail="Missing bearer token")

    user = decode_access_token(credentials.credentials)
    token = current_tenant_id.set(user.org_id)
    try:
        yield user
    finally:
        current_tenant_id.reset(token)


def require_roles(*allowed_roles: str):
    async def _guard(user: Annotated[AuthUser, Depends(get_current_user)]) -> AuthUser:
        if user.role not in allowed_roles:
            raise HTTPException(
                status_code=403,
                detail=f"Insufficient role '{user.role}'. Required: {', '.join(allowed_roles)}",
            )
        return user

    return _guard
