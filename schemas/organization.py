# schemas/organization.py
from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class OrganizationCreate(BaseModel):
    # plan istemciden alınmaz; yeni organizasyonlar sunucu tarafında 'free' oluşturulur
    name: str = Field(..., min_length=1, max_length=255, description="Organizasyon adı")


class OrganizationResponse(BaseModel):
    id: UUID
    name: str
    plan: str
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)
