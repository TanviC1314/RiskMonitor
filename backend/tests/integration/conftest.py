"""Shared fixtures. Each database test gets its own freshly migrated, disposable database."""

import uuid

import pytest
from sqlalchemy import text

from sentineltrade.common.database import database_url, make_engine
from sentineltrade.db.migrate import upgrade


@pytest.fixture
def empty_database():
    """URL of a new database with no tables; dropped after the test."""
    name = f"it_{uuid.uuid4().hex[:10]}"
    admin = make_engine().execution_options(isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE "{name}"'))
    try:
        yield database_url().set(database=name)
    finally:
        with admin.connect() as connection:
            connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        admin.dispose()


@pytest.fixture
def engine(empty_database):
    upgrade(empty_database)
    engine = make_engine(empty_database)
    yield engine
    engine.dispose()
