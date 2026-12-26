"""Table definitions.

Changes here need a matching migration in `migrations/versions`; an integration test fails if
the two differ.
"""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    Numeric,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData(
    naming_convention={
        "pk": "pk_%(table_name)s",
        "fk": "fk_%(table_name)s_%(column_0_name)s",
        "uq": "uq_%(table_name)s_%(column_0_name)s",
        "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    }
)

_TIMESTAMP = DateTime(timezone=True)
_MONEY = Numeric(24, 6)  # the schema allows 18 significant digits, up to 6 of them decimals

account = Table(
    "account",
    metadata,
    Column("account_id", Text, primary_key=True),
    Column("group_id", Text),
    Column("account_type", Text, nullable=False),
    Column("base_currency", Text, nullable=False),
)

trader = Table(
    "trader",
    metadata,
    Column("trader_id", Text, primary_key=True),
    Column("account_id", Text, ForeignKey("account.account_id"), nullable=False),
    Column("desk", Text, nullable=False),
)

instrument = Table(
    "instrument",
    metadata,
    Column("instrument_id", Text, primary_key=True),
    Column("symbol", Text, nullable=False, unique=True),
    Column("currency", Text, nullable=False),
    Column("exchange", Text, nullable=False),
    Column("tick_size", _MONEY, nullable=False),
    Column("reference_price", _MONEY, nullable=False),
    Column("average_order_size", Integer, nullable=False),
)

ingestion_run = Table(
    "ingestion_run",
    metadata,
    Column("run_id", Uuid, primary_key=True),
    Column("started_at", _TIMESTAMP, nullable=False),
    Column("last_flush_at", _TIMESTAMP, nullable=False),
    Column("consumer_group", Text, nullable=False),
    Column("code_version", Text, nullable=False),
    Column("accepted", BigInteger, nullable=False),
    Column("duplicates", BigInteger, nullable=False),
    Column("rejected", BigInteger, nullable=False),
    Column("late", BigInteger, nullable=False),
)


def _lineage_columns() -> list[Column]:
    """Where an event came from and how it got here. Present on every event table."""
    return [
        Column("schema_version", Integer, nullable=False),
        Column("source", Text, nullable=False),
        Column("event_ts", _TIMESTAMP, nullable=False),
        Column("ingested_at", _TIMESTAMP, nullable=False),
        Column("ingestion_run_id", Uuid, ForeignKey("ingestion_run.run_id"), nullable=False),
        Column("kafka_topic", Text, nullable=False),
        Column("kafka_partition", Integer, nullable=False),
        Column("kafka_offset", BigInteger, nullable=False),
        Column("is_late", Boolean, nullable=False),
        Column("payload", JSONB, nullable=False),  # the event exactly as validated
    ]


trading_event = Table(
    "trading_event",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column("event_type", Text, nullable=False),
    Column("account_id", Text, ForeignKey("account.account_id"), nullable=False),
    Column("trader_id", Text, ForeignKey("trader.trader_id"), nullable=False),
    Column("instrument_id", Text, ForeignKey("instrument.instrument_id"), nullable=False),
    Column("order_id", Text, nullable=False),
    Column("side", Text, nullable=False),
    Column("price", _MONEY, nullable=False),
    Column("quantity", BigInteger, nullable=False),
    Column("order_type", Text, nullable=False),
    Column("trade_id", Text),
    Column("match_id", Text),
    *_lineage_columns(),
)
Index(None, trading_event.c.event_ts, trading_event.c.event_id)
Index(None, trading_event.c.instrument_id, trading_event.c.event_ts)
Index(None, trading_event.c.account_id, trading_event.c.event_ts)
Index(None, trading_event.c.order_id)
Index(None, trading_event.c.match_id, postgresql_where=text("match_id IS NOT NULL"))

market_event = Table(
    "market_event",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column("event_type", Text, nullable=False),
    Column("instrument_id", Text, ForeignKey("instrument.instrument_id"), nullable=False),
    *_lineage_columns(),
)
Index(None, market_event.c.instrument_id, market_event.c.event_ts)

account_event = Table(
    "account_event",
    metadata,
    Column("event_id", Uuid, primary_key=True),
    Column("event_type", Text, nullable=False),
    Column("account_id", Text, ForeignKey("account.account_id"), nullable=False),
    Column("activity_type", Text, nullable=False),
    *_lineage_columns(),
)
Index(None, account_event.c.account_id, account_event.c.event_ts)

dead_letter_event = Table(
    "dead_letter_event",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column("reason", Text, nullable=False),
    Column("detail", Text, nullable=False),
    Column("source_topic", Text, nullable=False),
    Column("kafka_partition", Integer, nullable=False),
    Column("kafka_offset", BigInteger, nullable=False),
    Column("record_key", Text),
    Column("record_value", Text),
    Column("value_hash", Text, nullable=False),
    Column("failed_at", _TIMESTAMP, nullable=False),
    Column("ingestion_run_id", Uuid, ForeignKey("ingestion_run.run_id"), nullable=False),
    # A redelivered record is not recorded twice. The hash keeps records apart if a topic is
    # recreated and its offsets start again.
    UniqueConstraint(
        "source_topic",
        "kafka_partition",
        "kafka_offset",
        "value_hash",
        name="uq_dead_letter_event_position",
    ),
)
Index(None, dead_letter_event.c.reason)

alert = Table(
    "alert",
    metadata,
    Column("alert_id", Uuid, primary_key=True),
    Column("dedup_key", Text, nullable=False, unique=True),
    Column("category", Text, nullable=False),
    Column("account_id", Text, ForeignKey("account.account_id"), nullable=False),
    Column("instrument_id", Text, ForeignKey("instrument.instrument_id"), nullable=False),
    Column("detected_at", _TIMESTAMP, nullable=False),
    Column("event_from", _TIMESTAMP, nullable=False),
    Column("event_to", _TIMESTAMP, nullable=False),
    Column("risk_score", Numeric(4, 1), nullable=False),
    Column("severity", Text, nullable=False),
    Column("explanation", Text, nullable=False),
    Column("score_breakdown", JSONB, nullable=False),
    Column("triggered_rules", JSONB, nullable=False),
    Column("transaction_ids", JSONB, nullable=False),
    Column("code_version", Text, nullable=False),
)
Index(None, alert.c.detected_at, alert.c.alert_id)
Index(None, alert.c.account_id, alert.c.detected_at)
Index(None, alert.c.severity, alert.c.detected_at)

# No foreign key to the event tables: detection and ingestion read Kafka independently, so an
# alert may be raised before its events are stored. The event is copied, so an alert is complete
# on its own.
alert_evidence = Table(
    "alert_evidence",
    metadata,
    Column("alert_id", Uuid, ForeignKey("alert.alert_id"), primary_key=True),
    Column("event_id", Uuid, primary_key=True),
    Column("role", Text, nullable=False),
    Column("event_ts", _TIMESTAMP, nullable=False),
    Column("event", JSONB, nullable=False),
)
Index(None, alert_evidence.c.event_id)
