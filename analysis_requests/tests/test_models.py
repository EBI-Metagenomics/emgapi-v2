import uuid
from datetime import timedelta

import pytest
from django.db import IntegrityError
from django.utils import timezone

from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestFlowRun
from analysis_requests.next_action import ActionKind, BatchSummary, ListGroup

# Fake requester data only.


def make_request(**kwargs) -> AnalysisRequest:
    defaults = dict(
        rt_ticket_id=900201,
        study_accession="PRJEB70011",
        requester_name="A. Researcher",
        requester_email="a.researcher@example.org",
    )
    return AnalysisRequest.objects.create(**{**defaults, **kwargs})


def add_run(
    analysis: RequestedAnalysis, step: str, state: str, name: str = ""
) -> RequestFlowRun:
    return RequestFlowRun.objects.create(
        requested_analysis=analysis,
        step=step,
        flow_run_id=uuid.uuid4(),
        flow_run_name=name,
        state_type=state,
    )


@pytest.mark.django_db
def test_request_without_analysis_type_asks_to_choose():
    assert make_request().next_action().kind == ActionKind.CHOOSE_TYPE


@pytest.mark.django_db
def test_assembly_request_goes_through_its_steps():
    req = make_request()
    assembly = req.requested_analyses.create(
        analysis_type=RequestedAnalysis.AnalysisType.ASSEMBLY
    )
    assert assembly.steps == ["assemble", "assembly_analysis", "finalize"]
    assert req.next_action().kind == ActionKind.NOT_STARTED

    first = add_run(assembly, "assemble", "FAILED")
    assert req.next_action().kind == ActionKind.FAILED

    add_run(
        assembly, "assemble", "COMPLETED"
    )  # a retry: the newest run of a step counts
    action = req.next_action()
    assert (action.kind, action.step) == (ActionKind.NEXT_STEP, "assembly_analysis")
    assert first.pk in assembly.flow_runs.values_list("pk", flat=True)

    add_run(assembly, "assembly_analysis", "COMPLETED")
    batches = {
        assembly.pk: BatchSummary(total=2, completed=2, done=True, any_failed=False)
    }
    assert req.next_action(batches).kind == ActionKind.FINALIZE

    add_run(assembly, "finalize", "COMPLETED")
    assert req.next_action().kind == ActionKind.EMAIL_FINISHED
    assembly.finished_email_sent_at = timezone.now()
    assembly.save()
    assert req.next_action().kind == ActionKind.DONE


@pytest.mark.django_db
def test_existing_assemblies_type_skips_assembly():
    req = make_request()
    a = req.requested_analyses.create(
        analysis_type=RequestedAnalysis.AnalysisType.ASSEMBLY_ANALYSIS,
        assemblies_study_accession="PRJEB70099",
    )
    assert a.steps == ["assembly_analysis", "finalize"]
    assert req.next_action().step == "assembly_analysis"


@pytest.mark.django_db
def test_mixed_study_has_two_types_and_shows_most_urgent():
    req = make_request()
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    raw = req.requested_analyses.create(analysis_type="raw_reads")
    add_run(amplicon, "amplicon", "RUNNING")
    add_run(raw, "raw_reads", "PAUSED")
    assert req.next_action().kind == ActionKind.RESUME

    with pytest.raises(IntegrityError):
        req.requested_analyses.create(analysis_type="amplicon")


@pytest.mark.django_db
def test_new_requester_email_needs_action_until_replied_or_handled():
    req = make_request()
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    add_run(amplicon, "amplicon", "RUNNING")
    assert req.next_action().list_group == ListGroup.RUNNING

    now = timezone.now() - timedelta(hours=2)
    req.record_requester_email(at=now)
    assert req.has_new_requester_email
    assert req.next_action().kind == ActionKind.REPLY

    req.record_staff_reply(at=now + timedelta(minutes=5))
    assert not req.has_new_requester_email
    assert req.next_action().kind == ActionKind.RUNNING

    req.record_requester_email(at=now + timedelta(hours=1))
    assert req.has_new_requester_email
    req.mark_requester_email_handled()
    assert not req.has_new_requester_email


@pytest.mark.django_db
def test_blocked_on_ena_and_requester():
    req = make_request()
    req.requested_analyses.create(analysis_type="amplicon")
    req.mark_blocked(AnalysisRequest.BlockedOn.ENA, note="ENA ticket 12345")
    action = req.next_action()
    assert action.kind == ActionKind.BLOCKED
    assert action.label.startswith("Waiting for ENA since")
    assert action.list_group == ListGroup.WAITING
    req.clear_blocked()
    assert req.next_action().kind == ActionKind.NOT_STARTED

    # A new email from the requester ends a wait for the requester.
    req.mark_blocked(AnalysisRequest.BlockedOn.REQUESTER)
    req.record_requester_email()
    req.refresh_from_db()
    assert req.blocked_on is None
    assert req.next_action().kind == ActionKind.REPLY


@pytest.mark.django_db
def test_dismissed_note_comes_back_when_action_changes():
    req = make_request()
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    run = add_run(amplicon, "amplicon", "RUNNING")
    req.dismiss_next(req.next_action())
    assert req.is_next_dismissed(req.next_action())

    run.state_type = "COMPLETED"
    run.save()
    assert not req.is_next_dismissed(req.next_action())


@pytest.mark.django_db
def test_flow_run_link(monkeypatch):
    monkeypatch.setenv("PREFECT_UI_URL", "https://prefect.example.com/")
    req = make_request()
    run = add_run(
        req.requested_analyses.create(analysis_type="amplicon"), "amplicon", "RUNNING"
    )
    assert (
        run.prefect_link
        == f"https://prefect.example.com/runs/flow-run/{run.flow_run_id}"
    )


@pytest.mark.django_db
def test_stored_batch_progress_is_used_for_the_next_action():
    req = make_request()
    assembly = req.requested_analyses.create(analysis_type="assembly")
    add_run(assembly, "assemble", "COMPLETED")
    add_run(assembly, "assembly_analysis", "COMPLETED")
    assert req.next_action().label == "Assembly analysis: batches running"

    assembly.assembly_batches = {
        "total": 4,
        "completed": 4,
        "done": True,
        "any_failed": False,
    }
    assembly.save()
    assert req.next_action().kind == ActionKind.FINALIZE
