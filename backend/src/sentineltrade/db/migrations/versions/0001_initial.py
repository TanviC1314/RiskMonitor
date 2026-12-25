"""Reference data, event tables, dead letters and ingestion runs.

Revision ID: 0001
Revises:
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TIMESTAMP = sa.DateTime(timezone=True)
MONEY = sa.Numeric(24, 6)


def _lineage_columns(table: str) -> list:
    return [
        sa.Column("schema_version", sa.Integer, nullable=False),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("event_ts", TIMESTAMP, nullable=False),
        sa.Column("ingested_at", TIMESTAMP, nullable=False),
        sa.Column("ingestion_run_id", sa.Uuid, nullable=False),
        sa.Column("kafka_topic", sa.Text, nullable=False),
        sa.Column("kafka_partition", sa.Integer, nullable=False),
        sa.Column("kafka_offset", sa.BigInteger, nullable=False),
        sa.Column("is_late", sa.Boolean, nullable=False),
        sa.Column("payload", postgresql.JSONB, nullable=False),
        sa.ForeignKeyConstraint(
            ["ingestion_run_id"],
            ["ingestion_run.run_id"],
            name=f"fk_{table}_ingestion_run_id",
        ),
    ]


def _foreign_key(table: str, column: str, target: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint([column], [target], name=f"fk_{table}_{column}")


def upgrade() -> None:
    op.create_table(
        "account",
        sa.Column("account_id", sa.Text, nullable=False),
        sa.Column("group_id", sa.Text),
        sa.Column("account_type", sa.Text, nullable=False),
        sa.Column("base_currency", sa.Text, nullable=False),
        sa.PrimaryKeyConstraint("account_id", name="pk_account"),
    )
    op.create_table(
        "trader",
        sa.Column("trader_id", sa.Text, nullable=False),
        sa.Column("account_id", sa.Text, nullable=False),
        sa.Column("desk", sa.Text, nullable=False),
        sa.PrimaryKeyConstraint("trader_id", name="pk_trader"),
        _foreign_key("trader", "account_id", "account.account_id"),
    )
    op.create_table(
        "instrument",
        sa.Column("instrument_id", sa.Text, nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("exchange", sa.Text, nullable=False),
        sa.Column("tick_size", MONEY, nullable=False),
        sa.Column("reference_price", MONEY, nullable=False),
        sa.Column("average_order_size", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("instrument_id", name="pk_instrument"),
        sa.UniqueConstraint("symbol", name="uq_instrument_symbol"),
    )
    op.create_table(
        "ingestion_run",
        sa.Column("run_id", sa.Uuid, nullable=False),
        sa.Column("started_at", TIMESTAMP, nullable=False),
        sa.Column("last_flush_at", TIMESTAMP, nullable=False),
        sa.Column("consumer_group", sa.Text, nullable=False),
        sa.Column("code_version", sa.Text, nullable=False),
        sa.Column("accepted", sa.BigInteger, nullable=False),
        sa.Column("duplicates", sa.BigInteger, nullable=False),
        sa.Column("rejected", sa.BigInteger, nullable=False),
        sa.Column("late", sa.BigInteger, nullable=False),
        sa.PrimaryKeyConstraint("run_id", name="pk_ingestion_run"),
    )

    op.create_table(
        "trading_event",
        sa.Column("event_id", sa.Uuid, nullable=False),
        sa.Column("event_type", sa.Text, nullable=False),
        sa.Column("account_id", sa.Text, nullable=False),
        sa.Column("trader_id", sa.Text, nullable=False),
        sa.Column("instrument_id", sa.Text, nullable=False),
        sa.Column("order_id", sa.Text, nullable=False),
        sa.Column("side", sa.Text, nullable=False),
        sa.Column("price", MONEY, nullable=False),
        sa.Column("quantity", sa.BigInteger, nullable=False),
        sa.Column("order_type", sa.Text, nullable=False),
        sa.Column("trade_id", sa.Text),
        sa.Column("match_id", sa.Text),
        *_lineage_columns("trading_event"),
        sa.PrimaryKeyConstraint("event_id", name="pk_trading_event"),
        _foreign_key("trading_event", "account_id", "account.account_id"),
        _foreign_key("trading_event", "trader_id", "trader.trader_id"),
        _foreign_key("trading_event", "instrument_id", "instrument.instrument_id"),
    )
    op.create_index("ix_trading_event_event_ts_event_id", "trading_event", ["event_ts", "event_id"])
    op.create_index(
        "ix_trading_event_instrument_id_event_ts", "trading_event", ["instrument_id", "event_ts"]
    )
    op.create_index(
        "ix_trading_event_account_id_event_ts", "trading_event", ["account_id", "event_ts"]
    )
    op.create_index("ix_trading_event_order_id", "trading_event", ["order_id"])
    op.create_index(
        "ix_trading_event_match_id",
        "trading_event",
        ["match_id"],
        postgresql_where=sa.text("match_id IS NOT NULL"),
    )

    op.create_table(
        "market_event",
        sa.Column("event_id", sa.Uuid, nullable=False),
        sa.Column("event_type", sa.Text, nullable=False),
        sa.Column("instrument_id", sa.Text, nullable=False),
        *_lineage_columns("market_event"),
        sa.PrimaryKeyConstraint("event_id", name="pk_market_event"),
        _foreign_key("market_event", "instrument_id", "instrument.instrument_id"),
    )
    op.create_index(
        "ix_market_event_instrument_id_event_ts", "market_event", ["instrument_id", "event_ts"]
    )

    op.create_table(
        "account_event",
        sa.Column("event_id", sa.Uuid, nullable=False),
        sa.Column("event_type", sa.Text, nullable=False),
        sa.Column("account_id", sa.Text, nullable=False),
        sa.Column("activity_type", sa.Text, nullable=False),
        *_lineage_columns("account_event"),
        sa.PrimaryKeyConstraint("event_id", name="pk_account_event"),
        _foreign_key("account_event", "account_id", "account.account_id"),
    )
    op.create_index(
        "ix_account_event_account_id_event_ts", "account_event", ["account_id", "event_ts"]
    )

    op.create_table(
        "dead_letter_event",
        sa.Column("id", sa.BigInteger, sa.Identity(), nullable=False),
        sa.Column("reason", sa.Text, nullable=False),
        sa.Column("detail", sa.Text, nullable=False),
        sa.Column("source_topic", sa.Text, nullable=False),
        sa.Column("kafka_partition", sa.Integer, nullable=False),
        sa.Column("kafka_offset", sa.BigInteger, nullable=False),
        sa.Column("record_key", sa.Text),
        sa.Column("record_value", sa.Text),
        sa.Column("value_hash", sa.Text, nullable=False),
        sa.Column("failed_at", TIMESTAMP, nullable=False),
        sa.Column("ingestion_run_id", sa.Uuid, nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_dead_letter_event"),
        sa.UniqueConstraint(
            "source_topic",
            "kafka_partition",
            "kafka_offset",
            "value_hash",
            name="uq_dead_letter_event_position",
        ),
        _foreign_key("dead_letter_event", "ingestion_run_id", "ingestion_run.run_id"),
    )
    op.create_index("ix_dead_letter_event_reason", "dead_letter_event", ["reason"])


def downgrade() -> None:
    for table in (
        "dead_letter_event",
        "account_event",
        "market_event",
        "trading_event",
        "ingestion_run",
        "instrument",
        "trader",
        "account",
    ):
        op.drop_table(table)
