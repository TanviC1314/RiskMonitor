"""Request dependencies."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Path, Query, Request
from sqlalchemy import Connection

from sentineltrade.common.events import Identifier


def _connection(request: Request) -> Iterator[Connection]:
    with request.app.state.engine.connect() as connection:
        yield connection


Database = Annotated[Connection, Depends(_connection)]

# The same rules as stored identifiers, so nothing else ever reaches a query.
IdFilter = Annotated[Identifier | None, Query()]
IdPath = Annotated[Identifier, Path()]
