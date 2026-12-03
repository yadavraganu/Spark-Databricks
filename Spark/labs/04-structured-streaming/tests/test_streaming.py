import json
import time
from pathlib import Path
from run_stream import run_query


def _write(path: Path, name: str, rows: list[dict]):
    target = path / name
    target.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    time.sleep(0.03)


def test_file_stream_writes_window_results_and_resumes(spark, tmp_path, monkeypatch):
    import run_stream
    input_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    checkpoint = tmp_path / "checkpoint"
    input_dir.mkdir()
    monkeypatch.setattr(run_stream, "INPUT", input_dir)
    monkeypatch.setattr(run_stream, "OUTPUT", output_dir)
    monkeypatch.setattr(run_stream, "CHECKPOINT", checkpoint)

    _write(input_dir, "01-base.json", [
        {"event_id": "a", "user_id": "u", "event_ts": "2026-12-01T10:01:00", "amount": 3.0},
        {"event_id": "a", "user_id": "u", "event_ts": "2026-12-01T10:01:00", "amount": 3.0},
    ])
    _write(input_dir, "02-advance.json", [
        {"event_id": "b", "user_id": "v", "event_ts": "2026-12-01T10:20:00", "amount": 1.0},
    ])
    run_query(spark)
    assert checkpoint.exists()
    assert output_dir.exists()
    first = spark.read.parquet(str(output_dir))
    assert first.filter(first.user_id == "u").count() == 1

    _write(input_dir, "03-later.json", [
        {"event_id": "c", "user_id": "w", "event_ts": "2026-12-01T10:45:00", "amount": 2.0},
    ])
    run_query(spark)  # Same checkpoint; only the newly arrived file is processed.
    second = spark.read.parquet(str(output_dir))
    assert second.filter(second.user_id == "u").count() == 1
