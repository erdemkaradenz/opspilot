# api/runbooks.py
import hashlib
import io
import os
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pypdf import PdfReader
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.auth import WRITE_ROLES, AuthUser, get_current_user, require_roles
from core.observability import log_event
from core.rate_limit import enforce_rate_limit
from db.session import get_db
from models import DocumentChunk, Runbook, Service
from schemas.runbook import (
    MAX_RUNBOOK_CONTENT_CHARS,
    RunbookChunkResponse,
    RunbookCreate,
    RunbookDetailResponse,
    RunbookPdfCreate,
    RunbookResponse,
)

router = APIRouter(prefix="/runbooks", tags=["runbooks"])

RUNBOOK_RATE_LIMIT_MAX = 10
RUNBOOK_RATE_LIMIT_WINDOW_S = 60
CHUNK_SIZE_CHARS = 1_000
CHUNK_OVERLAP_CHARS = 150
MAX_CHUNKS_PER_RUNBOOK = 50
MAX_PDF_PAGES = 30


def chunk_text(
    text: str,
    *,
    chunk_size: int = CHUNK_SIZE_CHARS,
    overlap: int = CHUNK_OVERLAP_CHARS,
    max_chunks: int = MAX_CHUNKS_PER_RUNBOOK,
) -> list[str]:
    """Metni üst-sınırlı ve örtüşmeli (overlap) parçalara böler."""
    cleaned = text.strip()
    if not cleaned:
        return []

    chunks: list[str] = []
    step = max(1, chunk_size - overlap)
    start = 0
    while start < len(cleaned) and len(chunks) < max_chunks:
        piece = cleaned[start : start + chunk_size].strip()
        if piece:
            chunks.append(piece)
        if start + chunk_size >= len(cleaned):
            break
        start += step
    return chunks


def extract_pdf_text(pdf_bytes: bytes, *, max_pages: int = MAX_PDF_PAGES) -> str:
    """Saf Python pypdf ile sayfa ve metin boyutu sınırlı PDF metin çıkarımı."""
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
    except Exception as exc:
        raise HTTPException(
            status_code=400, detail="PDF dosyası ayrıştırılamadı."
        ) from exc

    if len(reader.pages) == 0:
        raise HTTPException(status_code=400, detail="PDF boş (0 sayfa).")
    if len(reader.pages) > max_pages:
        raise HTTPException(
            status_code=400,
            detail=f"PDF en fazla {max_pages} sayfa içerebilir.",
        )

    parts: list[str] = []
    total_len = 0
    for page in reader.pages:
        page_text = (page.extract_text() or "").replace("\x00", "").strip()
        if not page_text:
            continue
        remaining = MAX_RUNBOOK_CONTENT_CHARS - total_len
        if remaining <= 0:
            break
        parts.append(page_text[:remaining])
        total_len += len(parts[-1])

    extracted = "\n\n".join(parts).strip()
    if not extracted:
        raise HTTPException(
            status_code=400,
            detail="PDF içinden çıkarılabilir metin bulunamadı.",
        )
    return extracted


async def embed_chunk_safe(text: str) -> list[float] | None:
    """GEMINI_API_KEY tanımlıysa 768-dim vektör üretir; yoksa veya hata olursa None döner."""
    if not os.environ.get("GEMINI_API_KEY", "").strip():
        return None
    try:
        from workers.ai_worker import generate_embedding

        return await generate_embedding(text)
    except Exception as exc:  # noqa: BLE001
        log_event(
            "opspilot-api",
            "runbook_embedding_skipped",
            level="WARNING",
            error=str(exc),
        )
        return None


async def _ingest_runbook(
    *,
    db: AsyncSession,
    user: AuthUser,
    title: str,
    content: str,
    source_type: str,
    service_id: uuid.UUID | None,
) -> RunbookResponse:
    if service_id is not None:
        svc = await db.get(Service, service_id)
        if not svc or svc.org_id != user.org_id:
            raise HTTPException(
                status_code=404,
                detail="Belirtilen servis bu organizasyonda bulunamadı.",
            )

    pieces = chunk_text(content)
    if not pieces:
        raise HTTPException(status_code=400, detail="Runbook içeriği boş olamaz.")

    content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
    runbook = Runbook(
        org_id=user.org_id,
        service_id=service_id,
        title=title.strip(),
        source_type=source_type,
        content_hash=content_hash,
    )
    db.add(runbook)
    await db.flush()

    for idx, piece in enumerate(pieces):
        vec = await embed_chunk_safe(piece)
        db.add(
            DocumentChunk(
                org_id=user.org_id,
                runbook_id=runbook.id,
                chunk_index=idx,
                content=piece,
                embedding=vec,
            )
        )

    await db.commit()
    await db.refresh(runbook)

    return RunbookResponse(
        id=runbook.id,
        org_id=runbook.org_id,
        service_id=runbook.service_id,
        title=runbook.title,
        source_type=runbook.source_type,
        content_hash=runbook.content_hash,
        created_at=runbook.created_at,
        chunk_count=len(pieces),
    )


@router.post("", status_code=201, response_model=RunbookResponse)
async def create_runbook(
    request: Request,
    payload: RunbookCreate,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Markdown/düz metin runbook yükler, parçalara böler ve pgvector'e indeksler."""
    await enforce_rate_limit(
        request,
        f"rate_limit:runbooks:tenant:{user.org_id}",
        max_requests=RUNBOOK_RATE_LIMIT_MAX,
        window_seconds=RUNBOOK_RATE_LIMIT_WINDOW_S,
    )
    return await _ingest_runbook(
        db=db,
        user=user,
        title=payload.title,
        content=payload.content,
        source_type=payload.source_type,
        service_id=payload.service_id,
    )


@router.post("/pdf", status_code=201, response_model=RunbookResponse)
async def create_pdf_runbook(
    request: Request,
    payload: RunbookPdfCreate,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Base64 PDF runbook yükler, metni güvenli çıkarır, parçalar ve indeksler."""
    await enforce_rate_limit(
        request,
        f"rate_limit:runbooks:tenant:{user.org_id}",
        max_requests=RUNBOOK_RATE_LIMIT_MAX,
        window_seconds=RUNBOOK_RATE_LIMIT_WINDOW_S,
    )
    try:
        pdf_bytes = payload.decode_pdf_bytes()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    extracted_text = extract_pdf_text(pdf_bytes)
    return await _ingest_runbook(
        db=db,
        user=user,
        title=payload.title,
        content=extracted_text,
        source_type="pdf",
        service_id=payload.service_id,
    )


@router.get("", response_model=list[RunbookResponse])
async def list_runbooks(
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    """Oturumdaki kiracının runbook'larını sayfalı listeler."""
    stmt = (
        select(Runbook)
        .where(Runbook.org_id == user.org_id)
        .order_by(Runbook.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    runbooks = list((await db.execute(stmt)).scalars().all())
    if not runbooks:
        return []

    rb_ids = [r.id for r in runbooks]
    count_rows = (
        await db.execute(
            select(DocumentChunk.runbook_id, func.count())
            .where(
                DocumentChunk.org_id == user.org_id,
                DocumentChunk.runbook_id.in_(rb_ids),
            )
            .group_by(DocumentChunk.runbook_id)
        )
    ).all()
    counts = {row[0]: int(row[1]) for row in count_rows}

    return [
        RunbookResponse(
            id=r.id,
            org_id=r.org_id,
            service_id=r.service_id,
            title=r.title,
            source_type=r.source_type,
            content_hash=r.content_hash,
            created_at=r.created_at,
            chunk_count=counts.get(r.id, 0),
        )
        for r in runbooks
    ]


@router.get("/{runbook_id}", response_model=RunbookDetailResponse)
async def get_runbook(
    runbook_id: uuid.UUID,
    user: Annotated[AuthUser, Depends(get_current_user)],
    db: Annotated[AsyncSession, Depends(get_db)],
    chunk_limit: Annotated[int, Query(ge=1, le=50)] = 20,
    chunk_offset: Annotated[int, Query(ge=0)] = 0,
):
    """Tek bir runbook'u ve parçalarını kiracı izolasyonuyla döndürür."""
    runbook = await db.get(Runbook, runbook_id)
    if not runbook or runbook.org_id != user.org_id:
        raise HTTPException(status_code=404, detail="Runbook bulunamadı.")

    chunks_stmt = (
        select(DocumentChunk)
        .where(
            DocumentChunk.runbook_id == runbook.id,
            DocumentChunk.org_id == user.org_id,
        )
        .order_by(DocumentChunk.chunk_index.asc())
        .limit(chunk_limit)
        .offset(chunk_offset)
    )
    chunks = list((await db.execute(chunks_stmt)).scalars().all())

    return RunbookDetailResponse(
        id=runbook.id,
        org_id=runbook.org_id,
        service_id=runbook.service_id,
        title=runbook.title,
        source_type=runbook.source_type,
        content_hash=runbook.content_hash,
        created_at=runbook.created_at,
        chunk_count=len(chunks),
        chunks=[
            RunbookChunkResponse(
                id=c.id,
                chunk_index=c.chunk_index,
                content=c.content,
                has_embedding=c.embedding is not None,
            )
            for c in chunks
        ],
    )


@router.delete("/{runbook_id}", status_code=204)
async def delete_runbook(
    runbook_id: uuid.UUID,
    user: Annotated[AuthUser, Depends(require_roles(*WRITE_ROLES))],
    db: Annotated[AsyncSession, Depends(get_db)],
):
    """Kiracıya ait runbook'u ve bağlı tüm parçaları (CASCADE) siler."""
    runbook = await db.get(Runbook, runbook_id)
    if not runbook or runbook.org_id != user.org_id:
        raise HTTPException(status_code=404, detail="Runbook bulunamadı.")
    await db.delete(runbook)
    await db.commit()
    return Response(status_code=204)
