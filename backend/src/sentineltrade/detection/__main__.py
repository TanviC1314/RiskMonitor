"""Run the detection service.

    python -m sentineltrade.detection --reference data/demo/reference.json --idle-exit 10

Needs the database schema (`python -m sentineltrade.db upgrade`). `--rules` takes a JSON file such
as `{"spoofing": {"parameters": {"size_multiple": 6}}, "scoring": {"high_from": 75}}`.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from sentineltrade.common.database import make_engine
from sentineltrade.common.kafka import bootstrap_servers, consumer_config
from sentineltrade.common.logging import configure_logging
from sentineltrade.db.reference import load_reference
from sentineltrade.detection.alerts import ScoringConfig
from sentineltrade.detection.config import SpoofingConfig
from sentineltrade.detection.service import DetectionService
from sentineltrade.detection.store import PostgresAlertStore
from sentineltrade.generator.reference import ReferenceData
from sentineltrade.ingestion.pipeline import IngestionPipeline

logger = logging.getLogger(__name__)


class RulesFile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    spoofing: SpoofingConfig = SpoofingConfig()
    scoring: ScoringConfig = ScoringConfig()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m sentineltrade.detection",
        description="Raise surveillance alerts from the trade topics.",
    )
    parser.add_argument("--reference", type=Path, required=True, help="reference.json of the run")
    parser.add_argument("--rules", type=Path, help="JSON file of thresholds and score weights")
    parser.add_argument("--group-id", default="detection")
    parser.add_argument("--lateness", type=float, default=10.0, help="allowed lateness, seconds")
    parser.add_argument("--idle-exit", type=float, help="stop after this many quiet seconds")
    parser.add_argument("--topic-prefix", default="")
    parser.add_argument("--bootstrap-servers", default=None)
    args = parser.parse_args(argv)

    from confluent_kafka import Consumer

    configure_logging()
    rules = (
        RulesFile.model_validate_json(args.rules.read_text(encoding="utf-8"))
        if args.rules
        else RulesFile()
    )
    reference = ReferenceData.model_validate_json(args.reference.read_text(encoding="utf-8"))
    engine = make_engine()
    load_reference(engine, reference)  # alerts have foreign keys to it
    consumer = Consumer(
        consumer_config(args.group_id, args.bootstrap_servers or bootstrap_servers())
    )
    service = DetectionService(
        consumer,
        IngestionPipeline(reference, allowed_lateness_seconds=args.lateness),
        PostgresAlertStore(engine),
        config=rules.spoofing,
        scoring=rules.scoring,
        topic_prefix=args.topic_prefix,
        lateness_seconds=args.lateness,
    )
    try:
        service.run(idle_exit_seconds=args.idle_exit)
    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        consumer.close()
    print(json.dumps(dict(sorted(service.stats.items()))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
