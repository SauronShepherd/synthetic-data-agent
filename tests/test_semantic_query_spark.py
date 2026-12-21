import json
from argparse import Namespace
from unittest.mock import MagicMock, patch

import pytest

from sda.job_entrypoints.operational_contract_smoke_spark import run_contract
from sda.job_entrypoints.semantic_query_spark import parse_args
from sda.semantic_query_spark import SemanticQuerySparkError, execute_semantic_query_spark
from sda.semantic_surface_spark import SemanticSurfaceSparkError, publish_semantic_surface_spark

VIEW = "db.demo.summary"
REG = "db.demo.registry"
ANSWER = "db.demo.answers"


def query(spark, question="row_count", **kwargs):
    question_id = kwargs.pop("question_id", question)
    return execute_semantic_query_spark(
        spark,
        run_id="q",
        view_table=VIEW,
        registry_table=REG,
        answer_table=ANSWER,
        question_id=question_id,
        **kwargs,
    )


def test_policy_receipt():
    assert run_contract(Namespace(contract="genie")) == dict(
        contract="genie", allowed_query=True, raw_view_denied=True
    )


def test_bad_stale_flag(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        [
            "job",
            "--run-id",
            "r",
            "--view-table",
            VIEW,
            "--registry-table",
            REG,
            "--answer-table",
            ANSWER,
            "--question-id",
            "row_count",
            "--stale",
            "tru",
        ],
    )
    with pytest.raises(SystemExit):
        parse_args()


@pytest.mark.parametrize(
    "options",
    [dict(stale=True), dict(evidence_status="PENDING"), dict(question_id="unreviewed_question")],
)
def test_denied_before_read(options):
    with pytest.raises(SemanticQuerySparkError):
        query(None, **options)


def test_publish():
    spark = MagicMock()
    spark.table.return_value.columns = ["record_id", "status", "other"]

    def publish(source="db.demo.candidate", approved=True, columns="record_id,status"):
        return publish_semantic_surface_spark(
            spark,
            run_id="p",
            source_table=source,
            view_table=VIEW,
            registry_table=REG,
            columns=columns,
            approved=approved,
            approval_evidence="test-approval",
        )

    for args in [
        dict(source=REG.upper()),
        dict(approved=False),
        dict(columns="status,STATUS"),
        dict(columns="missing"),
    ]:
        with pytest.raises(SemanticSurfaceSparkError):
            publish(**args)
    spark.sql.assert_not_called()
    result = publish()
    assert result["columns"] == ("record_id", "status")
    assert (
        spark.sql.call_args_list[1]
        .args[0]
        .endswith("SELECT `record_id`, `status` FROM `db`.`demo`.`candidate`")
    )
    assert (
        spark.createDataFrame.call_args.args[0][0]["surface_fingerprint"]
        == result["surface_fingerprint"]
    )


@pytest.fixture
def frames():
    spark, registry, view = MagicMock(), MagicMock(), MagicMock()
    spark.table.side_effect = lambda name: registry if name.endswith("`registry`") else view
    registry.where.return_value.limit.return_value.count.return_value = 1
    view.columns = ["record_id", "status", "event_at"]
    view.count.return_value = 25
    with patch("sda.semantic_query_spark.__import__", return_value=MagicMock(), create=True):
        yield spark, registry, view


@pytest.mark.parametrize(
    ("question", "expected"),
    [("row_count", 25), ("column_count", 3), ("status_counts", {"active": 23, "closed": 2})],
)
def test_answer(frames, question, expected):
    spark, _, view = frames
    view.groupBy.return_value.count.return_value.orderBy.return_value.limit.return_value.collect.return_value = [
        dict(status="active", count=23),
        dict(status="closed", count=2),
    ]
    result = query(spark, question)
    assert result["result"] == {question: expected}
    assert json.loads(spark.createDataFrame.call_args.args[0][0]["answer_json"]) == result
    assert result["provenance"] == dict(view_table=VIEW, registry_table=REG)


@pytest.mark.parametrize("labels", [list(range(101)), [None, "None"], [1, "1"]])
def test_no_partial_or_ambiguous_answer(frames, labels):
    spark, _, view = frames
    groups = view.groupBy.return_value.count.return_value.orderBy.return_value
    groups.limit.return_value.collect.return_value = [dict(status=v, count=1) for v in labels]
    with pytest.raises(SemanticQuerySparkError):
        query(spark, "status_counts")
    groups.limit.assert_called_once_with(101)
    spark.createDataFrame.assert_not_called()


def test_unregistered(frames):
    spark, registry, view = frames
    registry.where.return_value.limit.return_value.count.return_value = 0
    with pytest.raises(SemanticQuerySparkError, match="registered"):
        query(spark)
    view.count.assert_not_called()


def test_customers_by_region(frames):
    spark, _, view = frames
    view.columns = ["record_id", "status", "event_at", "region"]
    view.groupBy.return_value.count.return_value.orderBy.return_value.limit.return_value.collect.return_value = [
        dict(region="Asturias", count=1),
        dict(region="Madrid", count=2),
    ]
    result = query(spark, "customers_by_region")
    assert result["result"] == {"customers_by_region": {"Asturias": 1, "Madrid": 2}}
