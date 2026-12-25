"""Keyset pagination. A cursor names the last row returned, so pages stay stable while new
events arrive and deep pages cost the same as the first."""

from __future__ import annotations

import base64
import binascii
import json
from datetime import datetime
from typing import Annotated, Generic, TypeVar
from uuid import UUID

from fastapi import Query
from pydantic import BaseModel

from sentineltrade.api.errors import ApiError

Item = TypeVar("Item")

Limit = Annotated[int, Query(ge=1, le=500, description="maximum items to return")]
Cursor = Annotated[
    str | None, Query(max_length=200, description="next_cursor of the previous page")
]


class Page(BaseModel, Generic[Item]):  # noqa: UP046 - the project supports Python 3.11
    items: list[Item]
    next_cursor: str | None


def encode_cursor(*parts: object) -> str:
    text = json.dumps([p.isoformat() if isinstance(p, datetime) else str(p) for p in parts])
    return base64.urlsafe_b64encode(text.encode()).decode()


def decode_cursor(cursor: str, *types: type) -> list:
    """Parse a cursor into `types`, rejecting anything this API did not produce."""
    parsers = {datetime: datetime.fromisoformat, UUID: UUID, int: int, str: str}
    try:
        parts = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        if not isinstance(parts, list) or len(parts) != len(types):
            raise ValueError("wrong shape")
        values = [parsers[kind](part) for kind, part in zip(types, parts, strict=True)]
        if any(isinstance(v, str) and "\x00" in v for v in values):
            raise ValueError("NUL")
        if any(isinstance(v, datetime) and v.tzinfo is None for v in values):
            raise ValueError("no timezone")
        if any(isinstance(v, int) and not 0 <= v < 2**63 for v in values):
            raise ValueError("out of range")
    except (ValueError, TypeError, binascii.Error) as error:
        raise ApiError(400, "INVALID_CURSOR", "the cursor is not valid") from error
    return values
