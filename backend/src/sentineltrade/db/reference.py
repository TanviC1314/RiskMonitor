"""Stores a run's reference data so events can point at it."""

from __future__ import annotations

from sqlalchemy import Engine, select
from sqlalchemy.dialects.postgresql import insert

from sentineltrade.db.schema import account, instrument, trader
from sentineltrade.generator.reference import ReferenceData


class ReferenceConflict(RuntimeError):
    """The database already holds different reference data under the same identifiers."""


def load_reference(engine: Engine, reference: ReferenceData) -> None:
    """Insert reference data. Loading the same data again does nothing.

    Generator runs with different seeds reuse identifiers for different accounts and
    instruments. Rather than overwrite, and silently change the meaning of stored events, a
    conflicting load fails and changes nothing.
    """
    tables = (
        (account, "account_id", reference.accounts),
        (trader, "trader_id", reference.traders),
        (instrument, "instrument_id", reference.instruments),
    )
    with engine.begin() as connection:
        for table, key, models in tables:
            rows = [model.model_dump() for model in models]
            connection.execute(insert(table).on_conflict_do_nothing(), rows)
            stored = {
                row[key]: dict(row)
                for row in connection.execute(
                    select(table).where(table.c[key].in_([r[key] for r in rows]))
                ).mappings()
            }
            different = [r[key] for r in rows if stored.get(r[key]) != r]
            if different:
                raise ReferenceConflict(
                    f"{table.name} already holds different data for {different[0]} "
                    f"(and {len(different) - 1} more). The database was loaded from another "
                    "generator run; use the same seed and sizes, or an empty database."
                )
