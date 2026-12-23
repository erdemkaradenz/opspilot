"""tenant scoped user email uniqueness (eliminate cross-tenant email squatting)

Revision ID: d4e6f8a1b303
Revises: c3d5e9f1a202
Create Date: 2026-12-22 18:20:00.000000

"""
from collections.abc import Sequence

from alembic import op

revision: str = "d4e6f8a1b303"
down_revision: str | Sequence[str] | None = "c3d5e9f1a202"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Global UNIQUE(email) kaldırılır, kiracı kapsamlı UNIQUE(org_id, email) eklenir."""
    op.execute("ALTER TABLE users DROP CONSTRAINT IF EXISTS users_email_key")
    op.execute("DROP INDEX IF EXISTS ix_users_email")
    op.create_unique_constraint("uq_users_org_email", "users", ["org_id", "email"])
    op.create_index("ix_users_email", "users", ["email"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_users_email", table_name="users")
    op.drop_constraint("uq_users_org_email", "users", type_="unique")
    op.create_unique_constraint("users_email_key", "users", ["email"])
