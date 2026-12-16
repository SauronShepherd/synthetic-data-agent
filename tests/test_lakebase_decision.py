from sda.lakebase_decision import LAKEBASE_DECISION, StoragePlane


def test_lakebase_decision_keeps_operational_and_analytical_planes_separate() -> None:
    LAKEBASE_DECISION.validate()
    assert LAKEBASE_DECISION.chosen_operational_store == "Lakebase Postgres Autoscaling"
    assert LAKEBASE_DECISION.analytical_store == "Unity Catalog and Delta"
    assert LAKEBASE_DECISION.boundary.owner_for("leases") is StoragePlane.OPERATIONAL_STATE
    assert LAKEBASE_DECISION.boundary.owner_for("profiles") is StoragePlane.ANALYTICAL_EVIDENCE
    assert "raw source rows" in LAKEBASE_DECISION.boundary.forbidden_operational_payloads


def test_lakebase_decision_records_all_candidates_and_revisit_conditions() -> None:
    names = {candidate.name for candidate in LAKEBASE_DECISION.candidates}
    assert names == {"Lakebase Postgres Autoscaling", "Delta tables", "External managed PostgreSQL"}
    assert len(LAKEBASE_DECISION.criteria) >= 6
    assert LAKEBASE_DECISION.revisit_triggers
    assert any("cost" in trigger for trigger in LAKEBASE_DECISION.revisit_triggers)
    assert "replacing the lakehouse" in LAKEBASE_DECISION.non_goals
