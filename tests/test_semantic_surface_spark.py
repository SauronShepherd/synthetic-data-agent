from __future__ import annotations

import pytest

from sda.semantic_surface_spark import SemanticSurfaceSparkError, _columns, _name


def test_semantic_surface_columns_are_safe() -> None:
    assert _columns("record_id,status") == ("record_id", "status")
    assert _name("workspace.sda_integration.sda_genie_view").object_name == "sda_genie_view"


def test_semantic_surface_rejects_unsafe_columns() -> None:
    with pytest.raises(SemanticSurfaceSparkError, match="unqualified"):
        _columns("source.status")
