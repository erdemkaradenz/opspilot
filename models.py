import uuid
from datetime import datetime

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    JSON,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy import Enum as SQLEnum
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from schemas.incident import IncidentSeverity


class Base(DeclarativeBase):
    pass


class Organization(Base):
    __tablename__ = "organizations"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    plan: Mapped[str] = mapped_column(String(50), default="free")
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, server_default=sa.func.now()
    )


class TenantAwareModel(Base):
    """
    Kritik: Tüm multi-tenant modeller bu sınıftan türeyecek.
    Eğer bir tabloya org_id koymayı unutursan bu sınıf seni korur.
    """

    __abstract__ = True

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
    )


class User(TenantAwareModel):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    email: Mapped[str] = mapped_column(String(255), nullable=False)
    password_hash: Mapped[str | None] = mapped_column(String(255), nullable=True)
    role: Mapped[str] = mapped_column(
        String(50), nullable=False
    )  # Owner, Admin, Engineer, Viewer

    __table_args__ = (
        UniqueConstraint("org_id", "email", name="uq_users_org_email"),
        Index(
            "ix_users_org_id", "org_id"
        ),  # 10 bin kullanıcıda veritabanının kilitlenmemesi için index!
        Index("ix_users_email", "email"),
    )


class Service(TenantAwareModel):
    __tablename__ = "services"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    environment: Mapped[str] = mapped_column(String(50), nullable=False)
    owner: Mapped[str] = mapped_column(String(255), nullable=False)

    __table_args__ = (Index("ix_services_org_id", "org_id"),)


class Incident(TenantAwareModel):
    __tablename__ = "incidents"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    service_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("services.id", ondelete="SET NULL"),
        nullable=True,
    )
    fingerprint: Mapped[str] = mapped_column(String(255), nullable=False)
    severity: Mapped[str] = mapped_column(
        SQLEnum(IncidentSeverity), default=IncidentSeverity.SEV_3, nullable=False
    )
    status: Mapped[str] = mapped_column(String(50), default="open")
    started_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, server_default=sa.func.now()
    )
    resolved_at: Mapped[datetime] = mapped_column(DateTime, nullable=True)

    # --- AI VE RAG KOLONLARI ---
    ai_rca_summary: Mapped[str] = mapped_column(Text, nullable=True)

    # Gemini embedding (MRL dimensions=768)
    embedding: Mapped[list[float]] = mapped_column(Vector(768), nullable=True)

    __table_args__ = (
        Index("ix_incidents_tenant_fingerprint", "org_id", "fingerprint"),
        Index(
            "uq_incidents_open_tenant_fingerprint",
            "org_id",
            "fingerprint",
            unique=True,
            postgresql_where=sa.text("status = 'open'"),
        ),
        Index(
            "ix_incidents_embedding_hnsw",
            "embedding",
            postgresql_using="hnsw",
            postgresql_ops={"embedding": "vector_cosine_ops"},
        ),
    )


class IncidentEvidence(TenantAwareModel):
    __tablename__ = "incident_evidence"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    incident_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("incidents.id", ondelete="CASCADE")
    )
    source_type: Mapped[str] = mapped_column(
        String(100)
    )  # Olayın kaynağı (örn: TELEMETRY)
    content: Mapped[dict] = mapped_column(JSON, nullable=False)  # Logun asıl gövdesi

    __table_args__ = (
        Index("ix_incident_evidence_incident_id", "incident_id"),
        Index("ix_incident_evidence_org_id", "org_id"),
    )


class Runbook(TenantAwareModel):
    __tablename__ = "runbooks"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    service_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("services.id", ondelete="SET NULL"),
        nullable=True,
    )
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    source_type: Mapped[str] = mapped_column(String(50), default="markdown", nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, server_default=sa.func.now()
    )

    __table_args__ = (
        Index("ix_runbooks_org_id", "org_id"),
        Index("ix_runbooks_org_service", "org_id", "service_id"),
    )


class DocumentChunk(TenantAwareModel):
    __tablename__ = "document_chunks"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    runbook_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("runbooks.id", ondelete="CASCADE"),
        nullable=False,
    )
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    embedding: Mapped[list[float] | None] = mapped_column(Vector(768), nullable=True)

    __table_args__ = (
        Index("ix_document_chunks_org_id", "org_id"),
        Index("ix_document_chunks_runbook_id", "runbook_id"),
        Index(
            "ix_document_chunks_embedding_hnsw",
            "embedding",
            postgresql_using="hnsw",
            postgresql_ops={"embedding": "vector_cosine_ops"},
        ),
    )
