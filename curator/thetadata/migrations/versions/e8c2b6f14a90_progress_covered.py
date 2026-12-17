"""Expirations covered by one theta.progress bulk row.

A null value is a single-expiration job. A bulk row stores the ISO dates,
comma-separated, that its ``expiration=*`` request is allowed to keep. The
progress key stays ``(dataset, date, expiration)``, and ``expiration`` is the
latest of those dates. This revision does not change the main Alembic chain.

Revision ID: e8c2b6f14a90
Revises: d7a1e4c09b56
Create Date: 2026-12-17

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from curator.thetadata.config import THETA_SCHEMA
from curator.thetadata.partitions import quote_ident

revision: str = "e8c2b6f14a90"
down_revision: str | None = "d7a1e4c09b56"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SCHEMA = quote_ident(THETA_SCHEMA)


def upgrade() -> None:
    """Add the nullable ``covered`` column.

    Returns:
        None.
    """
    op.add_column(
        "progress",
        sa.Column(
            "covered",
            sa.Text(),
            nullable=True,
            comment="Comma-separated expirations covered by one expiration=* request. Null for one expiration.",
        ),
        schema=_SCHEMA,
    )


def downgrade() -> None:
    """Remove the ``covered`` column.

    Returns:
        None.
    """
    op.drop_column("progress", "covered", schema=_SCHEMA)
