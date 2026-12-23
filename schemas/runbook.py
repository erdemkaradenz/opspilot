# schemas/runbook.py
import base64
import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_RUNBOOK_CONTENT_CHARS = 262_144  # 256 KB metin üst sınırı
MAX_PDF_DECODED_BYTES = 524_288  # 512 KB PDF üst sınırı


def _reject_nul(value: str) -> str:
    if "\x00" in value:
        raise ValueError("NUL baytı (\\x00) kabul edilmez.")
    return value


class RunbookCreate(BaseModel):
    title: str = Field(..., min_length=1, max_length=255)
    content: str = Field(..., min_length=1, max_length=MAX_RUNBOOK_CONTENT_CHARS)
    source_type: Literal["markdown", "text"] = "markdown"
    service_id: uuid.UUID | None = None

    @field_validator("title", "content")
    @classmethod
    def _validate_no_nul(cls, v: str) -> str:
        return _reject_nul(v)


class RunbookPdfCreate(BaseModel):
    title: str = Field(..., min_length=1, max_length=255)
    pdf_base64: str = Field(..., min_length=16, max_length=720_000)
    service_id: uuid.UUID | None = None

    @field_validator("title")
    @classmethod
    def _validate_title(cls, v: str) -> str:
        return _reject_nul(v)

    def decode_pdf_bytes(self) -> bytes:
        try:
            raw = base64.b64decode(self.pdf_base64, validate=True)
        except Exception as exc:
            raise ValueError("pdf_base64 geçerli bir base64 PDF içeriği değil.") from exc
        if len(raw) > MAX_PDF_DECODED_BYTES:
            raise ValueError(
                f"PDF boyutu {MAX_PDF_DECODED_BYTES} bayt sınırını aşamaz."
            )
        if not raw.startswith(b"%PDF"):
            raise ValueError("Geçersiz PDF başlığı (%PDF bekleniyor).")
        return raw


class RunbookChunkResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    chunk_index: int
    content: str
    has_embedding: bool = False


class RunbookResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    org_id: uuid.UUID
    service_id: uuid.UUID | None = None
    title: str
    source_type: str
    content_hash: str
    created_at: datetime
    chunk_count: int = 0


class RunbookDetailResponse(RunbookResponse):
    chunks: list[RunbookChunkResponse] = Field(default_factory=list)
