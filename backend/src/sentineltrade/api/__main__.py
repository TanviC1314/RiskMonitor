"""Serve the API.

    python -m sentineltrade.api

Interactive documentation is at http://127.0.0.1:8000/docs.
"""

from __future__ import annotations

import argparse

from sentineltrade.api.app import create_app
from sentineltrade.common.logging import configure_logging

LOOPBACK = ("127.0.0.1", "::1", "localhost")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sentineltrade.api")
    parser.add_argument("--host", default="127.0.0.1", choices=LOOPBACK)
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)

    import uvicorn

    configure_logging()
    # access_log off: the application logs each request itself, without query strings
    uvicorn.run(create_app(), host=args.host, port=args.port, access_log=False, log_config=None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
