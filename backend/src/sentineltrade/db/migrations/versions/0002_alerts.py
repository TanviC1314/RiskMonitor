"""Alerts and their evidence.

Revision ID: 0002
Revises: 0001
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TIMESTAMP = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "alert",
        sa.Column("alert_id", sa.Uuid, nullable=False),
        sa.Column("dedup_key", sa.Text, nullable=False),
        sa.Column("category", sa.Text, nullable=False),
        sa.Column("account_id", sa.Text, nullable=False),
        sa.Column("instrument_id", sa.Text, nullable=False),
        sa.Column("detected_at", TIMESTAMP, nullable=False),
        sa.Column("event_from", TIMESTAMP, nullable=False),
        sa.Column("event_to", TIMESTAMP, nullable=False),
        sa.Column("risk_score", sa.Numeric(4, 1), nullable=False),
        sa.Column("severity", sa.Text, nullable=False),
        sa.Column("explanation", sa.Text, nullable=False),
        sa.Column("score_breakdown", postgresql.JSONB, nullable=False),
        sa.Column("triggered_rules", postgresql.JSONB, nullable=False),
        sa.Column("transaction_ids", postgresql.JSONB, nullable=False),
        sa.Column("code_version", sa.Text, nullable=False),
        sa.PrimaryKeyConstraint("alert_id", name="pk_alert"),
        sa.UniqueConstraint("dedup_key", name="uq_alert_dedup_key"),
        sa.ForeignKeyConstraint(["account_id"], ["account.account_id"], name="fk_alert_account_id"),
        sa.ForeignKeyConstraint(
            ["instrument_id"], ["instrument.instrument_id"], name="fk_alert_instrument_id"
        ),
    )
    op.create_index("ix_alert_detected_at_alert_id", "alert", ["detected_at", "alert_id"])
    op.create_index("ix_alert_account_id_detected_at", "alert", ["account_id", "detected_at"])
    op.create_index("ix_alert_severity_detected_at", "alert", ["severity", "detected_at"])

    op.create_table(
        "alert_evidence",
        sa.Column("alert_id", sa.Uuid, nullable=False),
        sa.Column("event_id", sa.Uuid, nullable=False),
        sa.Column("role", sa.Text, nullable=False),
        sa.Column("event_ts", TIMESTAMP, nullable=False),
        sa.Column("event", postgresql.JSONB, nullable=False),
        sa.PrimaryKeyConstraint("alert_id", "event_id", name="pk_alert_evidence"),
        sa.ForeignKeyConstraint(
            ["alert_id"], ["alert.alert_id"], name="fk_alert_evidence_alert_id"
        ),
    )
    op.create_index("ix_alert_evidence_event_id", "alert_evidence", ["event_id"])


def downgrade() -> None:
    op.drop_table("alert_evidence")
    op.drop_table("alert")
