from __future__ import annotations

from pathlib import Path

from sda.publication_spark import _safe


def test_publication_safe_token_is_bounded() -> None:
    assert _safe("dataset/version with spaces") == "dataset_version_with_spaces"
    assert len(_safe("x" * 200)) == 80


def test_publication_entrypoint_contains_all_fail_closed_transitions() -> None:
    source = Path("src/sda/publication_spark.py").read_text(encoding="utf-8")
    for action in ("stage", "validate", "approve", "publish", "revoke"):
        assert f'"{action}"' in source
    assert "no passing technical validation report exists" in source
    assert "no approved privacy report exists" in source
