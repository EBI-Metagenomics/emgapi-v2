"""Import of the RT Helper extension's export. Fake requester data only."""

import io
import json
import uuid

import pytest
from django.core.management import CommandError, call_command

from analysis_requests.models import AnalysisRequest, RequestFlowRun
from analysis_requests.next_action import ActionKind
from analysis_requests.rt_helper_import import ExportFormatError, import_export

R1, R2, R3 = (str(uuid.uuid4()) for _ in range(3))


def export(*tickets):
    return {
        "format": "mgnify-rt-helper-export",
        "version": 1,
        "exportedAt": "2026-12-01T10:00:00Z",
        "tickets": list(tickets),
    }


ASSEMBLY = {
    "ticketId": "873732",
    "accession": "ERP108804",
    "type": "assembly",
    "privacy": "public",
    "requesterName": "A. Researcher",
    "email": "a.researcher@example.org",
    "tpa": "PRJEB99999",
    "runs": [
        {
            "id": R1,
            "step": "assemble",
            "accession": "ERP108804",
            "createdAt": "2026-10-01T09:00:00Z",
            "state": "COMPLETED",
        },
        {
            "id": R2,
            "step": "assemblyAnalysis",
            "accession": "PRJEB99999",
            "createdAt": "2026-11-01T09:00:00Z",
            "state": "COMPLETED",
        },
    ],
    "emails": {"confirm-public-assembly": "2026-10-01"},
    "batch": {
        "total": 4,
        "counts": {"COMPLETED": 4},
        "done": True,
        "anyFailed": False,
        "forRun": R2,
    },
}


@pytest.mark.django_db
def test_import_creates_requests_with_runs_and_progress():
    result = import_export(
        export(
            ASSEMBLY,
            {
                "ticketId": "900105",
                "accession": "PRJEB1",
                "type": "amplicon",
                "privacy": "private",
                "runs": [],
            },
        )
    )

    assert (result.created, result.runs_added, result.skipped) == (
        [873732, 900105],
        2,
        [],
    )
    request = AnalysisRequest.objects.get(rt_ticket_id=873732)
    assert (request.study_accession, request.requester_name, request.is_private) == (
        "ERP108804",
        "A. Researcher",
        False,
    )
    assembly = request.requested_analyses.get()
    assert assembly.assemblies_study_accession == "PRJEB99999"
    assert assembly.assembly_batches == {
        "total": 4,
        "completed": 4,
        "done": True,
        "any_failed": False,
    }
    action = request.next_action()
    assert (action.kind, action.label) == (
        ActionKind.FINALIZE,
        "Batches done — run finalize",
    )
    assert AnalysisRequest.objects.get(rt_ticket_id=900105).is_private


@pytest.mark.django_db
def test_reimport_keeps_edits_and_adds_only_new_runs():
    import_export(export(ASSEMBLY))
    request = AnalysisRequest.objects.get(rt_ticket_id=873732)
    request.requester_name = "Corrected Name"
    request.save()

    newer = dict(
        ASSEMBLY,
        runs=[
            *ASSEMBLY["runs"],
            {
                "id": R3,
                "step": "finalize",
                "createdAt": "2026-11-20",
                "state": "COMPLETED",
            },
        ],
        emails={"finished-assembly": "2026-11-21"},
    )
    result = import_export(export(newer))

    request.refresh_from_db()
    assert (result.updated, result.runs_added) == ([873732], 1)
    assert request.requester_name == "Corrected Name"
    assert RequestFlowRun.objects.count() == 3
    assert (
        request.next_action().kind == ActionKind.DONE
    )  # finalize done + finished email sent


@pytest.mark.django_db
def test_unusable_items_are_reported_not_imported():
    result = import_export(
        export(
            {
                "ticketId": "1",
                "type": "unknown",
                "runs": [{"id": R1, "step": "amplicon"}],
            },
            {
                "ticketId": "2",
                "type": "amplicon",
                "runs": [
                    {"id": "not-a-uuid", "step": "amplicon"},
                    {"id": R2, "step": "assemble"},
                ],
            },
            {"ticketId": "x"},
        )
    )
    assert result.created == [1, 2] and result.runs_added == 0
    assert len(result.skipped) == 4
    assert all("example.org" not in s for s in result.skipped)


def test_rejects_other_files():
    with pytest.raises(ExportFormatError):
        import_export({"tickets": []})
    with pytest.raises(ExportFormatError):
        import_export({"format": "mgnify-rt-helper-export", "version": 2})


@pytest.mark.django_db
def test_command_reads_standard_input(monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(export(ASSEMBLY))))
    out = io.StringIO()
    call_command("import_rt_helper_export", "-", stdout=out)
    assert "1 requests created, 0 updated, 2 runs linked." in out.getvalue()

    monkeypatch.setattr("sys.stdin", io.StringIO("not json"))
    with pytest.raises(CommandError):
        call_command("import_rt_helper_export", "-")


@pytest.mark.django_db
def test_imported_tickets_not_synced_yet_are_listed(admin_client):
    from django.urls import reverse

    import_export(export(ASSEMBLY))
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist")
    ).content.decode()
    assert ">#873732<" in page and "Batches done — run finalize" in page
