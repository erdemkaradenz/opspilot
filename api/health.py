# api/health.py
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

import api.ingestion as ingestion_api
from db.session import get_db

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live")
async def liveness():
    """Liveness probe: süreç ayakta ve yanıt verebiliyor."""
    return {"status": "ok"}


@router.get("/ready")
async def readiness(request: Request, db: Annotated[AsyncSession, Depends(get_db)]):
    """
    Readiness probe:
    - PostgreSQL kritik bağımlılıktır (kapalıysa 503).
    - Redis ve Kafka durumu raporlanır; Redis degrade olsa bile çekirdek sistem hazırdır.
    """
    checks = {"database": "ok", "redis": "degraded", "kafka": "unavailable"}

    try:
        await db.execute(text("SELECT 1"))
    except (SQLAlchemyError, OSError, TimeoutError):
        checks["database"] = "unavailable"
        return JSONResponse(
            status_code=503, content={"status": "not_ready", "checks": checks}
        )

    redis_client = getattr(request.app.state, "redis", None)
    if redis_client is not None:
        try:
            await redis_client.ping()
            checks["redis"] = "ok"
        except (RedisError, OSError, TimeoutError):
            checks["redis"] = "degraded"

    if ingestion_api.kafka_producer is not None:
        checks["kafka"] = "ok"

    return {"status": "ready", "checks": checks}
