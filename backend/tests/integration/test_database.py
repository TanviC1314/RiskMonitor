"""Migrations and reference data against a real PostgreSQL.

docker compose up -d --wait postgres
pytest -m integration
"""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import func, inspect, select

from sentineltrade.common.database import make_engine
from sentineltrade.db.migrate import downgrade, upgrade
from sentineltrade.db.reference import ReferenceConflict, load_reference
from sentineltrade.db.schema import account, instrument, metadata, trader
from sentineltrade.generator.reference import generate_reference_data

pytestmark = pytest.mark.integration


def count(engine, table):
    with engine.connect() as connection:
        return connection.scalar(select(func.count()).select_from(table))


def test_migrations_produce_exactly_the_declared_schema(engine):
    with engine.connect() as connection:
        differences = compare_metadata(MigrationContext.configure(connection), metadata)
    assert differences == []


def test_migrations_can_be_reversed_and_reapplied(empty_database):
    upgrade(empty_database)
    downgrade(empty_database)
    probe = make_engine(empty_database)
    assert inspect(probe).get_table_names() == ["alembic_version"]
    probe.dispose()
    upgrade(empty_database)


def test_reference_data_loads_once(engine):
    reference = generate_reference_data(seed=1, n_accounts=12, n_instruments=4)
    load_reference(engine, reference)
    load_reference(engine, reference)
    assert count(engine, account) == 12
    assert count(engine, trader) == len(reference.traders)
    assert count(engine, instrument) == 4


def test_conflicting_reference_data_is_refused_and_changes_nothing(engine):
    load_reference(engine, generate_reference_data(seed=1, n_accounts=12, n_instruments=4))
    bigger_other_run = generate_reference_data(seed=2, n_accounts=20, n_instruments=6)
    with pytest.raises(ReferenceConflict):
        load_reference(engine, bigger_other_run)
    assert count(engine, account) == 12
    assert count(engine, instrument) == 4
