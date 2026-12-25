"""Run the ingestion consumer.

    python -m sentineltrade.ingestion --reference data/demo/reference.json --database --idle-exit 10

`--database` needs the schema first: `python -m sentineltrade.db upgrade`.

Stop with Ctrl+C. Offsets of handled batches are already committed.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from sentineltrade.common.database import make_engine
from sentineltrade.common.kafka import bootstrap_servers, consumer_config, producer_config
from sentineltrade.common.logging import configure_logging, fields
from sentineltrade.db.reference import load_reference
from sentineltrade.generator.reference import ReferenceData
from sentineltrade.ingestion.consumer import IngestionService
from sentineltrade.ingestion.pipeline import IngestionPipeline
from sentineltrade.ingestion.postgres import PostgresSink
from sentineltrade.ingestion.sinks import JsonlSink, NullSink

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m sentineltrade.ingestion",
        description="Validate, deduplicate and dead-letter events from Kafka.",
    )
    parser.add_argument("--reference", type=Path, required=True, help="reference.json of the run")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--out", type=Path, help="append accepted events to this JSONL file")
    output.add_argument(
        "--database", action="store_true", help="store events and dead letters in PostgreSQL"
    )
    parser.add_argument("--group-id", default="ingestion")
    parser.add_argument("--lateness", type=float, default=10.0, help="allowed lateness, seconds")
    parser.add_argument("--idle-exit", type=float, help="stop after this many quiet seconds")
    parser.add_argument("--topic-prefix", default="")
    parser.add_argument("--bootstrap-servers", default=None)
    args = parser.parse_args(argv)

    from confluent_kafka import Consumer, Producer

    configure_logging()
    servers = args.bootstrap_servers or bootstrap_servers()
    reference = ReferenceData.model_validate_json(args.reference.read_text(encoding="utf-8"))
    if args.database:
        engine = make_engine()
        load_reference(engine, reference)  # events have foreign keys to it
        sink = PostgresSink(engine, consumer_group=args.group_id)
    else:
        sink = JsonlSink(args.out) if args.out else NullSink()
    consumer = Consumer(consumer_config(args.group_id, servers))
    service = IngestionService(
        consumer,
        Producer(producer_config(servers)),
        IngestionPipeline(reference, allowed_lateness_seconds=args.lateness),
        sink,
        topic_prefix=args.topic_prefix,
    )
    try:
        service.run(idle_exit_seconds=args.idle_exit)
    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        consumer.close()
        if isinstance(sink, JsonlSink):
            sink.close()
    if isinstance(sink, PostgresSink):
        service.stats.update(stored=sink.stored, already_stored=sink.already_stored)
    logger.info("ingestion stopped", extra=fields(**service.stats))
    print(json.dumps(dict(sorted(service.stats.items()))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
