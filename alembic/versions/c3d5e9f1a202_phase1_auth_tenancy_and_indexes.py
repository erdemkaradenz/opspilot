"""phase1_auth_tenancy_and_indexes

Revision ID: c3d5e9f1a202
Revises: b2f4a7c8d901
Create Date: 2026-12-20 18:45:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "c3d5e9f1a202"
down_revision: str | Sequence[str] | None = "b2f4a7c8d901"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add auth hash, service link, evidence tenancy, partial unique & HNSW indexes."""
    # 1. Users: password_hash
    op.add_column(
        "users", sa.Column("password_hash", sa.String(length=255), nullable=True)
    )

    # 2. Incidents: optional service_id FK
    op.add_column("incidents", sa.Column("service_id", sa.UUID(), nullable=True))
    op.create_foreign_key(
        "fk_incidents_service_id",
        "incidents",
        "services",
        ["service_id"],
        ["id"],
        ondelete="SET NULL",
    )

    # 3. IncidentEvidence: org_id backfill + NOT NULL + FK + indexes
    op.add_column("incident_evidence", sa.Column("org_id", sa.UUID(), nullable=True))
    op.execute(
        "UPDATE incident_evidence e "
        "SET org_id = i.org_id "
        "FROM incidents i "
        "WHERE e.incident_id = i.id AND e.org_id IS NULL;"
    )
    op.alter_column("incident_evidence", "org_id", nullable=False)
    op.create_foreign_key(
        "fk_incident_evidence_org_id",
        "incident_evidence",
        "organizations",
        ["org_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.create_index(
        "ix_incident_evidence_incident_id", "incident_evidence", ["incident_id"]
    )
    op.create_index("ix_incident_evidence_org_id", "incident_evidence", ["org_id"])

    # 4. Mevcut mükerrer 'open' kayıtları veri kaybetmeden kapat (en yenisi açık kalsın)
    op.execute(
        """
        WITH ranked AS (
            SELECT id,
                   ROW_NUMBER() OVER (
                       PARTITION BY org_id, fingerprint
                       ORDER BY started_at DESC, id DESC
                   ) AS rn
            FROM incidents
            WHERE status = 'open'
        )
        UPDATE incidents
        SET status = 'closed', resolved_at = COALESCE(resolved_at, now())
        WHERE id IN (SELECT id FROM ranked WHERE rn > 1);
        """
    )

    # 5. Kısmi tekil indeks: aynı kiracı + fingerprint için en fazla 1 'open' incident
    op.create_index(
        "uq_incidents_open_tenant_fingerprint",
        "incidents",
        ["org_id", "fingerprint"],
        unique=True,
        postgresql_where=sa.text("status = 'open'"),
    )

    # 6. pgvector HNSW indeksi (10k+ olayda Seq Scan önleme)
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_incidents_embedding_hnsw "
        "ON incidents USING hnsw (embedding vector_cosine_ops);"
    )


def downgrade() -> None:
    """Revert phase 1 schema additions."""
    op.execute("DROP INDEX IF EXISTS ix_incidents_embedding_hnsw;")
    op.drop_index("uq_incidents_open_tenant_fingerprint", table_name="incidents")
    op.drop_index("ix_incident_evidence_org_id", table_name="incident_evidence")
    op.drop_index("ix_incident_evidence_incident_id", table_name="incident_evidence")
    op.drop_constraint(
        "fk_incident_evidence_org_id", "incident_evidence", type_="foreignkey"
    )
    op.drop_column("incident_evidence", "org_id")
    op.drop_constraint("fk_incidents_service_id", "incidents", type_="foreignkey")
    op.drop_column("incidents", "service_id")
    op.drop_column("users", "password_hash")
