import uuid

import pytest
from django.urls import reverse

from analysis_requests.models import AnalysisRequest, RequestFlowRun


@pytest.mark.django_db
def test_admin_pages_load(admin_client):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900201, study_accession="PRJEB70011"
    )
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    RequestFlowRun.objects.create(
        requested_analysis=amplicon,
        step="amplicon",
        flow_run_id=uuid.uuid4(),
        state_type="RUNNING",
    )

    response = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist")
    )
    assert response.status_code == 200
    assert "Amplicon analysis: running" in response.content.decode()

    for url in [
        reverse("admin:analysis_requests_analysisrequest_change", args=[req.pk]),
        reverse("admin:analysis_requests_requestedanalysis_change", args=[amplicon.pk]),
        reverse("admin:analysis_requests_analysisrequest_add"),
    ]:
        assert admin_client.get(url).status_code == 200


@pytest.mark.django_db
def test_request_page_shows_cards_and_conversation_newest_first(admin_client):
    from datetime import datetime, timezone

    from analysis_requests.models import RequestMessage

    req = AnalysisRequest.objects.create(
        rt_ticket_id=900201,
        study_accession="PRJEB70011",
        requester_name="A. Researcher",
        requester_email="a.researcher@example.org",
        requester_notes="Samples 1–4 are controls.",
        rt_status="open",
        rt_owner="curator",
    )
    req.requested_analyses.create(analysis_type="assembly")
    at = lambda d: datetime(2026, 11, d, 9, tzinfo=timezone.utc)  # noqa: E731
    RequestMessage.objects.create(
        request=req,
        rt_transaction_id=1,
        rt_ticket_id=900201,
        kind="request",
        author="webform",
        sent_at=at(27),
        content="Study accession: PRJEB70011",
    )
    RequestMessage.objects.create(
        request=req,
        rt_transaction_id=2,
        rt_ticket_id=900201,
        kind="to_requester",
        author="curator",
        sent_at=at(28),
        content="Dear A. Researcher,\n\nOn Fri, 27 Nov 2026, someone wrote:\n> QUOTED-EARLIER-MESSAGE",
    )
    RequestMessage.objects.create(
        request=req,
        rt_transaction_id=3,
        rt_ticket_id=900201,
        kind="comment",
        author="curator",
        sent_at=at(29),
        content="Started assembly",
    )

    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()

    assert "#900201 · Assembly + analysis" in page  # analysis type in the title
    assert "Next: Not started" in page and "Dismiss" in page
    assert "a.researcher@example.org" in page and "Samples 1–4 are controls." in page
    assert "No MGnify study for PRJEB70011 yet" in page
    assert (
        page.index("Started assembly")
        < page.index("Dear A. Researcher")
        < page.index("Study accession: PRJEB70011")
    )
    assert "QUOTED-EARLIER-MESSAGE" not in page  # quoted earlier message dropped
    assert "Sending to RT is not connected yet" in page

    changelist = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist")
    ).content.decode()
    assert (
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
        in changelist
    )


@pytest.mark.django_db
def test_dismiss_hides_the_note_until_the_next_action_changes(admin_client):
    req = AnalysisRequest.objects.create(rt_ticket_id=900203, study_accession="PRJEB1")
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    page_url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    dismiss_url = reverse(
        "admin:analysis_requests_analysisrequest_dismiss_next", args=[req.pk]
    )

    assert admin_client.get(dismiss_url).status_code == 405  # POST only
    admin_client.post(dismiss_url, {"note": "stale|note"})
    assert (
        "Next: Not started" in admin_client.get(page_url).content.decode()
    )  # stale dismiss ignored

    response = admin_client.post(
        dismiss_url, {"note": req.next_action().note_id}, follow=True
    )
    assert "Next: Not started" not in response.content.decode()

    RequestFlowRun.objects.create(
        requested_analysis=amplicon,
        step="amplicon",
        flow_run_id=uuid.uuid4(),
        state_type="PAUSED",
    )
    assert (
        "Next: Amplicon analysis: waiting for resume"
        in admin_client.get(page_url).content.decode()
    )


def test_request_form_is_shown_one_field_per_line():
    from analysis_requests.request_page import format_request_form

    text = (
        "Study accession: PRJEB1;Public;Analysis type: Amplicon;Requester name: A. Researcher;"
        "Email: a@example.orgWebin: Webin-1;Additional notes: Two\nlines"
    )
    assert format_request_form(text).split("\n") == [
        "Study accession: PRJEB1",
        "Public",
        "Analysis type: Amplicon",
        "Requester name: A. Researcher",
        "Email: a@example.org",
        "Webin: Webin-1",
        "Additional notes: Two",
        "lines",
    ]
    assert format_request_form("Dear team, any news?") == "Dear team, any news?"
