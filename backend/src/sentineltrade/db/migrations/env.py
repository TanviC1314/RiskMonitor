"""Alembic environment. The connection comes from the caller or from the environment."""

from alembic import context

from sentineltrade.common.database import make_engine
from sentineltrade.db.schema import metadata


def run() -> None:
    engine = make_engine(context.config.attributes.get("url"))
    try:
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=metadata)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


run()
