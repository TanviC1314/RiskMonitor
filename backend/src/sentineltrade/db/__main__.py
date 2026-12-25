"""Database administration.

python -m sentineltrade.db upgrade
python -m sentineltrade.db load-reference data/demo/reference.json
"""

from __future__ import annotations

import argparse
from pathlib import Path

from sentineltrade.common.database import make_engine
from sentineltrade.db.migrate import upgrade
from sentineltrade.db.reference import load_reference
from sentineltrade.generator.reference import ReferenceData


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sentineltrade.db")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("upgrade", help="apply all migrations")
    load = commands.add_parser("load-reference", help="store a run's reference.json")
    load.add_argument("path", type=Path)
    args = parser.parse_args(argv)

    if args.command == "upgrade":
        upgrade()
        print("database is up to date")
    else:
        reference = ReferenceData.model_validate_json(args.path.read_text(encoding="utf-8"))
        load_reference(make_engine(), reference)
        print(
            f"loaded {len(reference.accounts)} accounts, {len(reference.traders)} traders, "
            f"{len(reference.instruments)} instruments"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
