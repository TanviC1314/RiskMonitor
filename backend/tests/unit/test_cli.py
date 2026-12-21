import json

from sentineltrade.generator.__main__ import main
from sentineltrade.generator.faults import Delivery
from sentineltrade.generator.labels import ScenarioLabel


def run_cli(tmp_path, *extra):
    code = main(["--out", str(tmp_path), "--seed", "9", "--duration", "120", *extra])
    assert code == 0


def test_writes_every_output_file(tmp_path, capsys):
    run_cli(tmp_path, "--spoofing", "2", "--duplicate-rate", "0.05", "--late-rate", "0.05")
    for name in ("events.jsonl", "labels.json", "faults.json", "reference.json", "config.json"):
        assert (tmp_path / name).is_file(), name
    summary = capsys.readouterr().out
    assert "wrote" in summary and "scenarios labelled" in summary


def test_event_file_holds_parseable_deliveries_in_arrival_order(tmp_path):
    run_cli(tmp_path, "--late-rate", "0.05")
    lines = (tmp_path / "events.jsonl").read_text(encoding="utf-8").splitlines()
    deliveries = [Delivery.model_validate_json(line) for line in lines]
    assert deliveries
    assert [d.arrival_ts for d in deliveries] == sorted(d.arrival_ts for d in deliveries)


def test_labels_live_in_their_own_file_and_not_in_the_events(tmp_path):
    run_cli(tmp_path, "--spoofing", "2")
    labels = [
        ScenarioLabel.model_validate(x) for x in json.loads((tmp_path / "labels.json").read_text())
    ]
    assert len(labels) <= 2 and labels
    assert "SCN-" not in (tmp_path / "events.jsonl").read_text(encoding="utf-8")


def test_same_arguments_produce_identical_files(tmp_path):
    first, second = tmp_path / "a", tmp_path / "b"
    for out in (first, second):
        main(["--out", str(out), "--seed", "3", "--duration", "30", "--duplicate-rate", "0.1"])
    assert (first / "events.jsonl").read_bytes() == (second / "events.jsonl").read_bytes()
