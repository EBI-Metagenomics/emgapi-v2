"""The request page's edit panel (design V2). Fake requester data only."""

import uuid

import pytest
from django.urls import reverse
from django.utils import timezone

from analysis_requests.models import AnalysisRequest, RequestFlowRun

EDIT = "admin:analysis_requests_analysisrequest_edit"
PAGE = "admin:analysis_requests_analysisrequest_page"


def post_data(**overrides):
    data = {
        "study_accession": "PRJEB1",
        "privacy": "public",
        "analysis_types": ["assembly"],
        "assemblies_study_accession": "",
        "requester_name": "A. Researcher",
        "requester_email": "a@example.org",
        "webin_submitter": "Webin-1",
        "requester_notes": "",
        "waiting_for": "nobody",
        "waiting_note": "",
    }
    data.update(overrides)
    return data


@pytest.fixture
def req(db):
    r = AnalysisRequest.objects.create(
        rt_ticket_id=901001,
        study_accession="PRJEB1",
        requester_name="A. Researcher",
        requester_email="a@example.org",
        webin_submitter="Webin-1",
        ena_access="public",
        ena_checked_at=timezone.now(),
    )
    r.requested_analyses.create(
        analysis_type="assembly",
        ena_checks={"verdict": "ok"},
        ena_checked_at=timezone.now(),
    )
    return r


def test_page_has_the_panel_with_current_values(admin_client, req):
    page = admin_client.get(reverse(PAGE, args=[req.pk])).content.decode()
    assert (
        "Edit request #901001" in page
        and 'x-on:click.prevent="editOpen = true"' in page
    )
    assert 'name="study_accession" value="PRJEB1"' in page
    assert 'value="assembly" checked' in page
    assert "editOpen: false" in page


def test_save_changes_fields_types_and_waiting(admin_client, req):
    response = admin_client.post(
        reverse(EDIT, args=[req.pk]),
        post_data(
            privacy="private",
            requester_name="A. Researcher-Smith",
            analysis_types=["assembly", "amplicon"],
            assemblies_study_accession="PRJEB9",
            waiting_for="ena",
            waiting_note="ENA ticket 123",
        ),
        follow=True,
    )
    page = response.content.decode()
    assert (
        "Saved: privacy, requester&#x27;s name, waiting, analysis types, assemblies study."
        in page
    )
    req.refresh_from_db()
    assert req.is_private and req.requester_name == "A. Researcher-Smith"
    assert (req.blocked_on, req.blocked_note) == ("ena", "ENA ticket 123")
    types = {
        a.analysis_type: a.assemblies_study_accession
        for a in req.requested_analyses.all()
    }
    assert types == {"assembly": "PRJEB9", "amplicon": ""}
    assert req.ena_checked_at is not None  # same study: the ENA results stay


def test_new_study_clears_ena_results_so_the_page_checks_again(admin_client, req):
    admin_client.post(reverse(EDIT, args=[req.pk]), post_data(study_accession="PRJEB2"))
    req.refresh_from_db()
    assert req.study_accession == "PRJEB2"
    assert (req.ena_checked_at, req.ena_access, req.ena_study) == (None, "", None)
    assert req.requested_analyses.get().ena_checks is None
    page = admin_client.get(reverse(PAGE, args=[req.pk])).content.decode()
    assert 'id="rq-ena-auto"' in page


def test_errors_reopen_the_panel_with_the_input_kept(admin_client, req):
    response = admin_client.post(
        reverse(EDIT, args=[req.pk]),
        post_data(study_accession="not-a-study", requester_email="nope"),
    )
    page = response.content.decode()
    assert response.status_code == 200 and "editOpen: true" in page
    assert (
        "Use a study accession such as PRJEB12345" in page
        and "Enter a valid email address." in page
    )
    assert 'value="not-a-study"' in page
    req.refresh_from_db()
    assert req.study_accession == "PRJEB1"  # nothing saved


def test_a_type_with_prefect_runs_cannot_be_removed(admin_client, req):
    RequestFlowRun.objects.create(
        requested_analysis=req.requested_analyses.get(),
        step="assemble",
        flow_run_id=uuid.uuid4(),
        state_type="RUNNING",
    )
    page = admin_client.post(
        reverse(EDIT, args=[req.pk]), post_data(analysis_types=["amplicon"])
    ).content.decode()
    assert "Assembly + analysis has Prefect runs and cannot be removed here." in page
    assert list(req.requested_analyses.values_list("analysis_type", flat=True)) == [
        "assembly"
    ]


def test_nothing_changed_and_post_only(admin_client, req):
    url = reverse(EDIT, args=[req.pk])
    assert admin_client.get(url).status_code == 405
    assert (
        "Nothing changed."
        in admin_client.post(url, post_data(), follow=True).content.decode()
    )
