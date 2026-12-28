"""The dashboard's TypeScript types must name the same fields the API returns."""

import re
from pathlib import Path

import pytest

from sentineltrade.api.app import create_app

TYPES = Path(__file__).parents[3] / "frontend" / "src" / "api" / "types.ts"
# TypeScript interface -> OpenAPI schema
MODELS = {
    "AlertSummary": "AlertSummary",
    "AlertDetail": "AlertDetail",
    "ScoreComponent": "ScoreComponent",
    "RuleHit": "RuleHit",
    "Evidence": "Evidence",
}


def interfaces() -> dict[str, set[str]]:
    found = {}
    pattern = r"export interface (\w+)(?:<\w+>)?(?: extends (\w+))? \{(.*?)\n\}"
    for name, parent, body in re.findall(pattern, TYPES.read_text(encoding="utf-8"), re.S):
        fields = set(re.findall(r"^  (\w+)\??:", body, re.M))
        found[name] = fields | found.get(parent, set())
    return found


@pytest.fixture(scope="module")
def schemas():
    return create_app(engine=object()).openapi()["components"]["schemas"]


@pytest.mark.parametrize(("interface", "schema"), MODELS.items())
def test_fields_match(schemas, interface, schema):
    assert interfaces()[interface] == set(schemas[schema]["properties"])
