"""Command line: write a synthetic run (events, labels, faults, reference data) to a folder.

python -m sentineltrade.generator --seed 7 --duration 300 --spoofing 3 --out data/run-7
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

from sentineltrade.generator.faults import FaultConfig, apply_faults
from sentineltrade.generator.flow import FlowConfig, generate_events


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m sentineltrade.generator",
        description="Generate synthetic trading events (synthetic data only).",
    )
    parser.add_argument("--out", type=Path, default=Path("data/run"), help="output folder")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duration", type=float, default=60.0, help="simulated seconds")
    parser.add_argument("--rate", type=float, default=20.0, help="order actions per second")
    parser.add_argument("--accounts", type=int, default=50)
    parser.add_argument("--instruments", type=int, default=10)
    parser.add_argument("--spoofing", type=int, default=0, help="spoofing scenarios to inject")
    faults = parser.add_argument_group("data faults (probability per event, 0 to 1)")
    faults.add_argument("--duplicate-rate", type=float, default=0.0)
    faults.add_argument("--missing-field-rate", type=float, default=0.0)
    faults.add_argument("--invalid-value-rate", type=float, default=0.0)
    faults.add_argument("--unknown-reference-rate", type=float, default=0.0)
    faults.add_argument("--late-rate", type=float, default=0.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    flow = FlowConfig(
        seed=args.seed,
        duration_seconds=args.duration,
        arrival_rate=args.rate,
        n_accounts=args.accounts,
        n_instruments=args.instruments,
        spoofing_scenarios=args.spoofing,
    )
    fault_config = FaultConfig(
        seed=args.seed,
        duplicate_rate=args.duplicate_rate,
        missing_field_rate=args.missing_field_rate,
        invalid_value_rate=args.invalid_value_rate,
        unknown_reference_rate=args.unknown_reference_rate,
        late_rate=args.late_rate,
    )

    result = generate_events(flow)
    stream = apply_faults(result.events, fault_config)

    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    with (out / "events.jsonl").open("w", encoding="utf-8") as handle:
        for delivery in stream.deliveries:
            handle.write(delivery.model_dump_json() + "\n")
    # Labels and the fault manifest are ground truth for evaluation, kept out of the stream.
    (out / "labels.json").write_text(
        json.dumps([json.loads(label.model_dump_json()) for label in result.labels], indent=2),
        encoding="utf-8",
    )
    (out / "faults.json").write_text(
        json.dumps([json.loads(f.model_dump_json()) for f in stream.faults], indent=2),
        encoding="utf-8",
    )
    (out / "reference.json").write_text(
        result.reference.model_dump_json(indent=2), encoding="utf-8"
    )
    (out / "config.json").write_text(
        json.dumps(
            {
                "flow": json.loads(flow.model_dump_json()),
                "faults": json.loads(fault_config.model_dump_json()),
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    by_topic = Counter(d.topic for d in stream.deliveries)
    print(f"wrote {len(stream.deliveries)} records to {out}")
    for topic, count in sorted(by_topic.items()):
        print(f"  {topic}: {count}")
    print(f"scenarios labelled: {len(result.labels)} (skipped: {result.skipped_scenarios})")
    print(f"faults injected: {len(stream.faults)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
