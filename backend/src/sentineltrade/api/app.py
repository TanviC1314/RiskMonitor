"""The HTTP API.

Read-only, and not yet authenticated: authentication and role-based access are a later
milestone, so it must only be bound to the local machine.
"""

from __future__ import annotations

import logging
import time
import uuid

from fastapi import FastAPI, Request
from sqlalchemy import Engine, text

from sentineltrade.api.deps import Database
from sentineltrade.api.errors import error_response, register_error_handlers
from sentineltrade.api.routes import alerts, data_quality, events, reference
from sentineltrade.common.database import make_engine
from sentineltrade.common.logging import fields

logger = logging.getLogger(__name__)


def create_app(engine: Engine | None = None) -> FastAPI:
    app = FastAPI(
        title="SentinelTrade API",
        version="0.1.0",
        description=(
            "Portfolio project over synthetic data. Not affiliated with any financial institution."
        ),
    )
    app.state.engine = engine or make_engine()
    register_error_handlers(app)

    @app.middleware("http")
    async def log_requests(request: Request, call_next):
        request_id = uuid.uuid4().hex  # generated here; client-supplied ids are not trusted
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            logger.exception("unhandled error", extra=fields(request_id=request_id))
            response = error_response(500, "INTERNAL_ERROR", "an unexpected error occurred")
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cache-Control"] = "no-store"
        logger.info(
            "request",
            extra=fields(
                request_id=request_id,
                method=request.method,
                path=request.url.path,
                status=response.status_code,
                duration_ms=round((time.perf_counter() - started) * 1000, 1),
            ),
        )
        return response

    @app.get("/health", tags=["health"], summary="The process is running")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready", tags=["health"], summary="The database answers")
    def ready(database: Database) -> dict[str, str]:
        database.execute(text("SELECT 1"))
        return {"status": "ready"}

    for router in (alerts.router, events.router, reference.router, data_quality.router):
        app.include_router(router)
    return app
