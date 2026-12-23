# db/session.py
import os

from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# SQLAlchemy do_orm_execute tenant izolasyon hook'unu kaydetmek için import zorunlu
import database  # noqa: F401

load_dotenv()

# Senkron URL'yi async driver'a çeviriyoruz (asyncpg kullanacak)
ASYNC_DB_URL = os.environ.get("DATABASE_URL", "").replace(
    "postgresql://", "postgresql+asyncpg://"
)

engine = (
    create_async_engine(
        ASYNC_DB_URL, pool_size=5, max_overflow=10, pool_pre_ping=True
    )
    if ASYNC_DB_URL
    else None
)
AsyncSessionLocal = (
    async_sessionmaker(engine, expire_on_commit=False) if engine else None
)


async def get_db():
    """FastAPI Dependency: Her request için bir DB oturumu açar, işlem bitince kapatır."""
    if AsyncSessionLocal is None:
        raise RuntimeError("DATABASE_URL yapılandırılmamış.")
    async with AsyncSessionLocal() as session:
        yield session
