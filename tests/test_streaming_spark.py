from __future__ import annotations

from pathlib import Path

import pytest

from sda.streaming_spark import StreamingSparkError, _checkpoint_path, stream_table_names


def test_stream_table_names_are_run_scoped() -> None:
    names = stream_table_names("workspace.sda_integration", "stream/run")
    assert names[0].endswith("sda_stream_events__stream_run")
    assert names[1].endswith("sda_stream_manifest__stream_run")


def test_stream_table_names_reject_unsafe_schema() -> None:
    with pytest.raises(StreamingSparkError, match="catalog.schema"):
        stream_table_names("workspace", "run")


def test_plain_checkpoint_ids_are_run_scoped() -> None:
    assert _checkpoint_path("checkpoint/one", "run/one") == (
        "dbfs:/tmp/sda-stream-checkpoints/run_one-checkpoint_one"
    )


def test_continuous_adapter_uses_structured_streaming_available_now() -> None:
    source = Path("src/sda/streaming_spark.py").read_text(encoding="utf-8")
    assert "spark.readStream.table" in source
    assert ".writeStream.format(\"delta\")" in source
    assert ".trigger(availableNow=True)" in source
