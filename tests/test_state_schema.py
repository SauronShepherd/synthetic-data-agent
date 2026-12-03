from pathlib import Path


def test_lakebase_schema_contains_immutable_feedback_contract() -> None:
    sql = (Path(__file__).parents[1] / "schema" / "lakebase" / "001_state_schema.sql").read_text(
        encoding="utf-8"
    )
    assert "CREATE TABLE IF NOT EXISTS sda_feedback" in sql
    assert "REFERENCES sda_runs(run_id)" in sql
    assert "sda_feedback_run_time" in sql
    assert "sda_feedback_identity_nonempty" in sql


def test_lakebase_schema_contains_immutable_transition_history() -> None:
    sql = (Path(__file__).parents[1] / "schema" / "lakebase" / "001_state_schema.sql").read_text(
        encoding="utf-8"
    )
    assert "CREATE TABLE IF NOT EXISTS sda_transition_events" in sql
    assert "sda_transition_events_run_time" in sql
    assert "CREATE TABLE IF NOT EXISTS sda_run_steps" in sql
    assert (
        "CONSTRAINT sda_run_steps_run_step_attempt UNIQUE(run_id, step_name, attempt_number)" in sql
    )
    assert "request_id TEXT NOT NULL REFERENCES sda_generation_requests(request_id)" in sql
    assert "CREATE TABLE IF NOT EXISTS sda_artifact_uses" in sql
    assert "CREATE TABLE IF NOT EXISTS sda_generation_plans" in sql


def test_lakebase_schema_tracks_schema_versions() -> None:
    sql = (Path(__file__).parents[1] / "schema" / "lakebase" / "001_state_schema.sql").read_text(
        encoding="utf-8"
    )
    assert "CREATE TABLE IF NOT EXISTS sda_schema_versions" in sql
    assert "schema_version TEXT PRIMARY KEY" in sql
