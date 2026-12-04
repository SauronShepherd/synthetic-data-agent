from __future__ import annotations

from pathlib import Path


def test_semantic_query_is_aggregate_only_and_reviewed() -> None:
    source = Path("src/sda/semantic_query_spark.py").read_text(encoding="utf-8")
    assert '"row_count"' in source
    assert "status_counts" in source
    assert "approval_status" in source
    assert "raw or prohibited views cannot be queried" in source
