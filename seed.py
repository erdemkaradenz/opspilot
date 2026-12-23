# seed.py
"""
İdempotent tohumlama scripti.
Varsayılan organizasyonu oluşturur (eğer yoksa).
Konteyner ayağa kalkarken `alembic upgrade head`'den sonra çalıştırılır.
"""

import asyncio
import os
import sys
import uuid

from dotenv import load_dotenv
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from core.auth import hash_password
from models import Organization, User

load_dotenv()

# Veritabanı URL'sini al, yoksa direkt çöksün (Fail-fast prensibi)
DB_URL = os.environ.get("DATABASE_URL")
if not DB_URL:
    print("[HATA] DATABASE_URL çevre değişkeni bulunamadı!")
    sys.exit(1)

# Eğer lokalden gelen URL 'asyncpg' içermiyorsa güvenli bir şekilde ekle
if DB_URL.startswith("postgresql://"):
    DB_URL = DB_URL.replace("postgresql://", "postgresql+asyncpg://", 1)

# Bağlantı motorunu oluştur
engine = create_async_engine(DB_URL, echo=False)
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False)

DEFAULT_ORG_NAME = os.environ.get("SEED_ORG_NAME", "Default Organization").strip() or "Default Organization"
DEFAULT_ORG_ID_ENV = os.environ.get("SEED_ORG_ID", "").strip()
DEFAULT_ADMIN_EMAIL = os.environ.get("SEED_ADMIN_EMAIL", "admin@opspilot.local")
# Güvenlik: Varsayılan admin şifresi ASLA kodda hardcode edilmez; env yoksa admin oluşturulmaz.
DEFAULT_ADMIN_PASSWORD = os.environ.get("SEED_ADMIN_PASSWORD", "").strip()


async def seed():
    try:
        async with AsyncSessionLocal() as session:
            if DEFAULT_ORG_ID_ENV:
                explicit_org_id = uuid.UUID(DEFAULT_ORG_ID_ENV)
                existing = await session.get(Organization, explicit_org_id)
            else:
                explicit_org_id = None
                existing = (
                    await session.execute(
                        select(Organization).where(Organization.name == DEFAULT_ORG_NAME)
                    )
                ).scalar_one_or_none()

            if existing:
                target_org_id = existing.id
                print(
                    f"[SEED] Varsayılan organizasyon zaten mevcut: {existing.name} ({existing.id})"
                )
            else:
                target_org_id = explicit_org_id or uuid.uuid4()
                default_org = Organization(
                    id=target_org_id,
                    name=DEFAULT_ORG_NAME,
                    plan="free",
                )
                session.add(default_org)
                await session.flush()
                print(
                    f"[SEED] Varsayılan organizasyon başarıyla oluşturuldu: {default_org.name} ({target_org_id})"
                )

            if not DEFAULT_ADMIN_PASSWORD:
                print(
                    "[SEED] SEED_ADMIN_PASSWORD tanımlı değil; varsayılan admin oluşturma atlandı."
                )
            else:
                existing_admin = (
                    await session.execute(
                        select(User).where(
                            User.org_id == target_org_id,
                            User.email == DEFAULT_ADMIN_EMAIL,
                        )
                    )
                ).scalar_one_or_none()
                if existing_admin:
                    print(
                        f"[SEED] Varsayılan admin zaten mevcut: {existing_admin.email}"
                    )
                else:
                    session.add(
                        User(
                            org_id=target_org_id,
                            email=DEFAULT_ADMIN_EMAIL,
                            password_hash=hash_password(DEFAULT_ADMIN_PASSWORD),
                            role="Admin",
                        )
                    )
                    print(
                        f"[SEED] Varsayılan admin oluşturuldu: {DEFAULT_ADMIN_EMAIL}"
                    )

            await session.commit()

    except Exception as e:  # noqa: BLE001
        print(f"[SEED HATA] Tohumlama işlemi sırasında kritik bir hata oluştu: {e!s}")
        sys.exit(1)  # Konteynerin hatalı durumda çalışmasını engelle (Crash-loop'a sok)

    finally:
        # MİMARIN KİLİDİ: Asenkron motoru temiz bir şekilde kapat
        await engine.dispose()
        print("[SEED] Veritabanı bağlantısı güvenli bir şekilde kapatıldı.")


if __name__ == "__main__":
    asyncio.run(seed())
