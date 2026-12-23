from datetime import datetime, timezone
from typing import Generic, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, Field

# Mevcut AI çıktımızı içe aktarıyoruz
from schemas.ai import RootCauseAnalysis

T = TypeVar("T")

class EventEnvelope(BaseModel, Generic[T]):
    """
    Kurumsal Olay Zarfı (Event Envelope):
    Kafka'dan geçen her mesaj bu standart zarfın içinde olmalıdır.
    """
    event_id: UUID = Field(default_factory=uuid4, description="Olayın benzersiz kimliği")
    event_type: str = Field(..., description="Olayın tipi (örn: RCARequested, AnalysisCompleted)")
    occurred_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc), 
        description="Olayın gerçekleşme zamanı"
    )
    tenant_id: UUID = Field(..., description="İzolasyon için Kiracı (Organization) kimliği")
    correlation_id: str | None = Field(None, description="Uçtan uca izleme (Tracing) için correlation ID")
    payload: T = Field(..., description="Olayın asıl içeriği")


class RCARequestedPayload(BaseModel):
    """
    Incident Engine'in AI Worker'ı tetiklemek için gönderdiği olayın yükü (Payload).
    """
    incident_id: UUID = Field(..., description="Analiz edilecek olayın UUID'si")
    job_id: str = Field(..., description="AI analiz işinin (Job) benzersiz kimliği")
    force_reanalyze: bool = Field(False, description="Daha önce analiz edildiyse bile zorla tekrar analiz et")


class AnalysisCompletedPayload(BaseModel):
    """
    AI Worker'ın işi bitince Notification Adapter'a fırlatacağı olayın yükü (Payload).
    """
    incident_id: UUID = Field(..., description="Analiz edilen olayın UUID'si")
    job_id: str = Field(..., description="AI analiz işinin (Job) benzersiz kimliği")
    severity: str = Field(..., description="Olayın şiddet seviyesi (örn: SEV-1, SEV-2)")
    rca_result: RootCauseAnalysis = Field(..., description="Yapay zekanın ürettiği kök neden ve çözüm raporu")
