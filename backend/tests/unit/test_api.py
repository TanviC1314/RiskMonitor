"""Request validation and error handling. None of these need a database."""

import base64
from contextlib import contextmanager

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from sentineltrade.api.app import create_app


class StubEngine:
    """Hands out no connection; raises `error` if a request gets as far as the database."""

    def __init__(self, error=None):
        self.error, self.connects = error, 0

    @contextmanager
    def connect(self):
        self.connects += 1
        if self.error:
            raise self.error
        yield None


def client(error=None):
    engine = StubEngine(error)
    return TestClient(create_app(engine)), engine


def test_health_does_not_touch_the_database():
    api, engine = client()
    response = api.get("/health")
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-ID"]
    assert engine.connects == 0


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/events?limit=0",
        "/api/v1/alerts?severity=CRITICAL",
        "/api/v1/alerts?min_score=101",
        "/api/v1/alerts/not-a-uuid",
        "/api/v1/events?limit=501",
        "/api/v1/events?event_type=NONSENSE",
        "/api/v1/events?since=2026-01-15T10:00:00",  # no timezone
        "/api/v1/events?account_id=a%00b",
        "/api/v1/events?account_id=" + "x" * 65,
        "/api/v1/events/not-a-uuid",
        "/api/v1/accounts/a%00b",
        "/api/v1/data-quality/dead-letters?reason=NONSENSE",
    ],
)
def test_bad_input_is_rejected_with_a_structured_error(path):
    api, _ = client()
    response = api.get(path)
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "INVALID_REQUEST"
    assert error["details"][0]["field"]


def test_validation_errors_do_not_echo_the_input():
    api, _ = client()
    response = api.get("/api/v1/events?limit=<script>")
    assert "<script>" not in response.text


@pytest.mark.parametrize(
    "cursor",
    [
        "%%%",
        "bm90IGpzb24=",
        base64.urlsafe_b64encode(b'{"a":1}').decode(),
        base64.urlsafe_b64encode(b'["2026-01-15T10:00:00", "x"]').decode(),
        base64.urlsafe_b64encode(b"[1, 2]").decode(),
    ],
)
def test_forged_cursors_are_rejected(cursor):
    api, _ = client()
    response = api.get("/api/v1/events", params={"cursor": cursor})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_CURSOR"


def test_unknown_routes_and_methods_use_the_same_error_shape():
    api, _ = client()
    assert api.get("/nope").json()["error"]["code"] == "NOT_FOUND"
    assert api.post("/api/v1/events").json()["error"]["code"] == "METHOD_NOT_ALLOWED"


def test_an_unreachable_database_is_a_503_without_details():
    api, _ = client(OperationalError("SELECT secret", {}, Exception("password=hunter2")))
    response = api.get("/health/ready")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
    assert "hunter2" not in response.text and "SELECT" not in response.text


def test_unexpected_errors_are_a_500_without_details():
    api, _ = client(RuntimeError("internal path C:/secret"))
    response = api.get("/api/v1/accounts")
    assert response.status_code == 500
    assert response.json() == {
        "error": {"code": "INTERNAL_ERROR", "message": "an unexpected error occurred"}
    }
    assert response.headers["X-Request-ID"]
