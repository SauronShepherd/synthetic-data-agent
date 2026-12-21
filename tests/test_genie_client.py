import pytest

from sda.genie_client import GenieClient, GenieClientError


def test_genie_client_runs_conversation_and_extracts_evidence() -> None:
    calls = []
    responses = iter(
        [
            {"conversation_id": "c1", "message_id": "m1"},
            {
                "status": "COMPLETED",
                "attachments": [{"sql": "SELECT 1", "query_result": {"rows": [[1]]}}],
                "references": [{"type": "table", "name": "approved_view"}],
            },
        ]
    )

    def transport(method, path, body):
        calls.append((method, path, body))
        return next(responses)

    evidence = GenieClient(space_id="space", transport=transport).run("How many customers?")
    assert evidence.conversation_id == "c1"
    assert evidence.sql == "SELECT 1"
    assert evidence.result == {"rows": [[1]]}
    assert calls[0][0] == "POST"


def test_genie_client_times_out() -> None:
    client = GenieClient(
        space_id="space",
        timeout_seconds=0,
        transport=lambda *_: {"status": "RUNNING"},
    )
    with pytest.raises(GenieClientError, match="timed out"):
        client.wait_for_message("c", "m")
