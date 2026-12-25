import pytest

from sentineltrade.common.database import ConfigurationError, database_url


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for name in ("DATABASE_URL", "PASSWORD", "USER", "HOST", "PORT", "DB"):
        monkeypatch.delenv(name if name == "DATABASE_URL" else f"POSTGRES_{name}", raising=False)


def test_password_is_required():
    with pytest.raises(ConfigurationError, match="POSTGRES_PASSWORD"):
        database_url()


def test_url_is_built_from_the_compose_variables(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss/word%1")
    monkeypatch.setenv("POSTGRES_PORT", "55432")
    url = database_url()
    assert (url.host, url.port, url.database) == ("127.0.0.1", 55432, "sentineltrade")
    assert url.password == "p@ss/word%1"
    assert "p@ss" not in str(url)  # printing a URL never reveals the password


def test_explicit_url_wins(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "ignored")
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://u:p@db:5432/other")
    assert database_url().database == "other"
