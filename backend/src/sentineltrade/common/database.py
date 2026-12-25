"""Database connection settings, taken from the environment."""

from __future__ import annotations

import os

from sqlalchemy import URL, Engine, create_engine, make_url


class ConfigurationError(RuntimeError):
    pass


def database_url() -> URL:
    """`DATABASE_URL` if set, otherwise built from the `POSTGRES_*` variables Compose uses."""
    explicit = os.environ.get("DATABASE_URL")
    if explicit:
        return make_url(explicit)
    password = os.environ.get("POSTGRES_PASSWORD")
    if not password:
        raise ConfigurationError(
            "Set DATABASE_URL, or POSTGRES_PASSWORD (optionally with POSTGRES_USER, "
            "POSTGRES_HOST, POSTGRES_PORT and POSTGRES_DB)."
        )
    return URL.create(
        "postgresql+psycopg",
        username=os.environ.get("POSTGRES_USER", "sentineltrade"),
        password=password,
        # not "localhost": the Compose port is bound to IPv4 only
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.environ.get("POSTGRES_PORT", "55432")),
        database=os.environ.get("POSTGRES_DB", "sentineltrade"),
    )


def make_engine(url: URL | str | None = None) -> Engine:
    # hide_parameters keeps event data out of error messages and therefore out of logs
    return create_engine(url or database_url(), pool_pre_ping=True, hide_parameters=True)
