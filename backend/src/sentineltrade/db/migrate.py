"""Run Alembic migrations from code."""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import URL

_MIGRATIONS = Path(__file__).parent / "migrations"


def _config(url: URL | str | None) -> Config:
    config = Config()
    config.set_main_option("script_location", str(_MIGRATIONS).replace("%", "%%"))
    config.attributes["url"] = url  # passed as an object, so passwords need no escaping
    return config


def upgrade(url: URL | str | None = None, revision: str = "head") -> None:
    command.upgrade(_config(url), revision)


def downgrade(url: URL | str | None = None, revision: str = "base") -> None:
    command.downgrade(_config(url), revision)
