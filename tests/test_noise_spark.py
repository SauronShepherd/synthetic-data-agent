from __future__ import annotations

from pathlib import Path

import pytest

from sda.noise import SUPPORTED_DEFECTS
from sda.noise_spark import _TARGET_COLUMNS, NoiseSparkError, _target_column, noise_table_names


def test_noise_destinations_keep_clean_and_noisy_baselines_separate() -> None:
    names = noise_table_names("sda_dev.sda_integration", "noise/one")
    assert names[0].endswith("sda13_clean__noise_one")
    assert names[1].endswith("sda13_noisy__noise_one")
    assert names[0] != names[1]


def test_noise_destinations_reject_unsafe_schema() -> None:
    with pytest.raises(NoiseSparkError, match="catalog.schema"):
        noise_table_names("sda_dev", "run")


def test_noise_selection_avoids_unpartitioned_window_and_driver_collection() -> None:
    source = (Path(__file__).parents[1] / "src" / "sda" / "noise_spark.py").read_text(
        encoding="utf-8"
    )

    assert "row_number().over" not in source
    assert '.orderBy(F.col("__selection_key"), F.col("record_id"))' in source
    assert 'clean.join(selected, on="record_id", how="left")' in source
    assert ".collect(" not in source


def test_spark_adapter_exposes_every_local_defect_family() -> None:
    assert set(_TARGET_COLUMNS) == set(SUPPORTED_DEFECTS)
    assert all(_target_column(defect_type).strip() for defect_type in SUPPORTED_DEFECTS)


def test_spark_adapter_dispatches_every_local_defect_family() -> None:
    source = (Path(__file__).parents[1] / "src" / "sda" / "noise_spark.py").read_text(
        encoding="utf-8"
    )

    for defect_type in SUPPORTED_DEFECTS:
        assert defect_type in source
    assert "defect type is not implemented" in source
