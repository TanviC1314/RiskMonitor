"""Stores alerts. Saving the same alert again does nothing."""

from __future__ import annotations

from importlib.metadata import version

from sqlalchemy import Engine
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import InterfaceError, OperationalError

from sentineltrade.db.schema import alert as alert_table
from sentineltrade.db.schema import alert_evidence
from sentineltrade.detection.alerts import Alert
from sentineltrade.ingestion.sinks import TransientError


class PostgresAlertStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def save(self, alert: Alert) -> bool:
        """Write the alert with its evidence in one transaction. False if it already exists."""
        row = alert.model_dump(mode="json", exclude={"evidence"})
        row.update(
            alert_id=alert.alert_id,
            detected_at=alert.detected_at,
            event_from=alert.event_from,
            event_to=alert.event_to,
            code_version=version("sentineltrade"),
        )
        try:
            with self._engine.begin() as connection:
                statement = insert(alert_table).on_conflict_do_nothing(index_elements=["dedup_key"])
                inserted = connection.execute(
                    statement.returning(alert_table.c.alert_id), row
                ).first()
                if inserted is None:
                    return False
                connection.execute(
                    insert(alert_evidence),
                    [{"alert_id": alert.alert_id} | item.model_dump() for item in alert.evidence],
                )
        except (OperationalError, InterfaceError) as error:
            reason = str(error.orig).splitlines()[0] if error.orig else type(error).__name__
            raise TransientError(f"database unavailable: {reason}") from None
        return True
