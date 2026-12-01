import uuid

import pytest
from django.urls import reverse

from analysis_requests.models import AnalysisRequest, RequestFlowRun


@pytest.mark.django_db
def test_admin_pages_load(admin_client):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900201, study_accession="PRJEB70011", rt_status="open"
    )
    amplicon = req.requested_analyses.create(analysis_type="amplicon")
    RequestFlowRun.objects.create(
        requested_analysis=amplicon,
        step="amplicon",
        flow_run_id=uuid.uuid4(),
        state_type="RUNNING",
    )

    response = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist"), {"owner": "all"}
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
    # the reply box above the conversation also holds template texts, so look in the conversation only
    conversation = page[page.index("CONVERSATION") :]
    assert (
        conversation.index("Started assembly")
        < conversation.index("Dear A. Researcher")
        < conversation.index("Study accession: PRJEB70011")
    )
    assert "QUOTED-EARLIER-MESSAGE" not in page  # quoted earlier message dropped

    changelist = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist"), {"owner": "all"}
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


@pytest.mark.django_db
def test_requests_list_groups_open_tickets_by_next_step(admin_client, admin_user):
    def make(ticket, owner="curator", status="open", private=False, **kw):
        req = AnalysisRequest.objects.create(
            rt_ticket_id=ticket,
            study_accession=f"PRJEB{ticket}",
            rt_owner=owner,
            rt_status=status,
            is_private=private,
            requester_name=f"Requester {ticket}",
            **kw,
        )
        return req

    failed = make(1)
    a = failed.requested_analyses.create(analysis_type="assembly")
    RequestFlowRun.objects.create(
        requested_analysis=a,
        step="assemble",
        flow_run_id=uuid.uuid4(),
        state_type="CANCELLED",
    )
    running = make(2, private=True)
    r = running.requested_analyses.create(analysis_type="raw_reads")
    RequestFlowRun.objects.create(
        requested_analysis=r,
        step="raw_reads",
        flow_run_id=uuid.uuid4(),
        state_type="RUNNING",
    )
    make(3).requested_analyses.create(analysis_type="amplicon")  # not started
    make(4, owner="someone-else").requested_analyses.create(analysis_type="amplicon")
    make(5, status="resolved").requested_analyses.create(analysis_type="amplicon")

    url = reverse("admin:analysis_requests_analysisrequest_changelist")
    # "Owner: me" is the default, also for a user owning no open tickets (e.g. "admin" locally).
    assert "0 open tickets you own" in admin_client.get(url).content.decode()

    page = admin_client.get(url, {"owner": "all"}).content.decode()
    assert (
        page.index("Needs action") < page.index("Running") < page.index("Not started")
    )
    assert "Assembly: cancelled" in page and "Raw-reads analysis: running" in page
    assert ">#5<" not in page  # resolved tickets are not listed
    assert "4 open tickets" in page
    assert (
        reverse("admin:analysis_requests_analysisrequest_page", args=[failed.pk])
        in page
    )

    # With the user's name as an RT owner, the default shows their tickets.
    admin_user.username = "curator"
    admin_user.save()
    page = admin_client.get(url).content.decode()
    assert "3 open tickets you own" in page and ">#4<" not in page
    assert "4 open tickets" in admin_client.get(url, {"owner": "all"}).content.decode()
    assert (
        "1 open ticket you own"
        in admin_client.get(url, {"privacy": "private"}).content.decode()
    )
    assert (
        "1 open ticket you own"
        in admin_client.get(url, {"type": "assembly"}).content.decode()
    )

    # The standard table is still there, for search and bulk actions.
    table = admin_client.get(reverse("admin:analysis_requests_analysisrequest_table"))
    assert table.status_code == 200


@pytest.mark.django_db
def test_sync_rt_queue_button(admin_client, monkeypatch, settings):
    from analysis_requests.rt_sync import SyncResult

    url = reverse("admin:analysis_requests_analysisrequest_sync_rt")
    assert admin_client.get(url).status_code == 405  # POST only

    monkeypatch.setattr(settings.EMG_CONFIG.rt, "token", None)
    assert "needs an RT token" in admin_client.post(url, follow=True).content.decode()

    monkeypatch.setattr(settings.EMG_CONFIG.rt, "token", "fake-token-for-test")
    monkeypatch.setattr(
        "analysis_requests.admin.sync_queue",
        lambda: SyncResult(created=[1], updated=[2, 3], failed=[4]),
    )
    page = admin_client.post(url, follow=True).content.decode()
    assert (
        "RT synced: 1 new, 2 updated, 0 unchanged, 0 not analysis requests, 1 failed (#4)."
        in page
    )


@pytest.mark.django_db
def test_run_ena_checks_button_and_bulk_action(admin_client, monkeypatch):
    from analysis_requests import ena_checks
    from analysis_requests.tests.test_ena_checks import run, study_data

    monkeypatch.setattr(
        ena_checks,
        "fetch_ena_data",
        lambda acc, with_assemblies=False: study_data([run()]),
    )
    req = AnalysisRequest.objects.create(rt_ticket_id=900202, study_accession="PRJEB1")
    req.requested_analyses.create(analysis_type="raw_reads")

    response = admin_client.get(
        reverse(
            "admin:analysis_requests_analysisrequest_run_ena_checks_detail",
            args=[req.pk],
        ),
        follow=True,
    )
    assert response.status_code == 200
    page = response.content.decode()
    assert "ENA checks for #900202 · PRJEB1: raw_reads: ok." in page
    assert "All checks passed" in page  # results shown on the request page

    response = admin_client.post(
        reverse("admin:analysis_requests_analysisrequest_changelist"),
        {"action": "run_ena_checks_on_selected", "_selected_action": [req.pk]},
        follow=True,
    )
    assert (
        "ENA checks for #900202 · PRJEB1: raw_reads: ok." in response.content.decode()
    )


@pytest.mark.django_db
def test_ena_card_on_request_page_and_run_checks_button(admin_client, monkeypatch):
    from analysis_requests import ena_checks
    from analysis_requests.tests.test_ena_checks import run, study_data

    runs = [run(library_strategy="AMPLICON"), run(), run(fastq_ftp="")]
    monkeypatch.setattr(
        ena_checks,
        "fetch_ena_data",
        lambda acc, with_assemblies=False: study_data(runs),
    )
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900301, study_accession="PRJEB1", rt_status="open"
    )
    req.requested_analyses.create(analysis_type="raw_reads")
    page_url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])

    before = admin_client.get(page_url).content.decode()
    assert "ENA checks" in before and "Checking the study in ENA" in before

    run_url = reverse(
        "admin:analysis_requests_analysisrequest_run_ena_checks", args=[req.pk]
    )
    assert admin_client.get(run_url).status_code == 405  # POST only
    response = admin_client.post(run_url)
    assert response.url.endswith("#ena")

    page = admin_client.get(page_url).content.decode()
    assert "Some checks raised warnings" in page
    assert "1 of 3 runs will be analysed" in page
    assert "Mixed study: 1 of 3 runs are AMPLICON" in page
    assert "This study also has data for Amplicon analysis" in page
    assert "Show checks" in page
    title = page[page.index("<span>ENA checks") :][:300]
    assert (
        "· checked " in title and " ago</span>" in title
    )  # time of the check next to the card title

    changelist = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist"), {"owner": "all"}
    ).content.decode()
    assert f'href="{page_url}"' in changelist  # the ticket number opens the page
    assert "Run checks<" not in changelist  # no row buttons in the list


@pytest.mark.django_db
def test_request_page_shows_admin_messages(admin_client, monkeypatch):
    """The conversation must not hide Django's messages (e.g. the result of Run checks)."""
    from analysis_requests import ena_checks
    from analysis_requests.tests.test_ena_checks import run, study_data

    monkeypatch.setattr(
        ena_checks,
        "fetch_ena_data",
        lambda acc, with_assemblies=False: study_data([run()]),
    )
    req = AnalysisRequest.objects.create(rt_ticket_id=900302, study_accession="PRJEB1")
    req.requested_analyses.create(analysis_type="raw_reads")
    run_url = reverse(
        "admin:analysis_requests_analysisrequest_run_ena_checks", args=[req.pk]
    )
    page = admin_client.post(run_url, follow=True).content.decode()
    assert "ENA checks for #900302 · PRJEB1: raw_reads: ok." in page


@pytest.mark.django_db
def test_reply_box_suggests_a_filled_template_and_sends_on_post(
    admin_client, monkeypatch
):
    import json

    from analysis_requests import rt_send

    req = AnalysisRequest.objects.create(
        rt_ticket_id=900401,
        study_accession="PRJEB1",
        requester_name="A. Researcher",
        requester_email="a@example.org",
        is_private=True,
        rt_status="open",
    )
    req.requested_analyses.create(analysis_type="amplicon")
    page_url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    page = admin_client.get(page_url).content.decode()
    assert "tpl: 'confirm-private-amplicon'" in page
    texts = json.loads(
        page.split('id="rq-template-texts" type="application/json">')[1].split(
            "</script>"
        )[0]
    )
    assert texts["confirm-private-amplicon"].startswith("Dear A. Researcher,")
    highlights = json.loads(
        page.split('id="rq-template-highlights" type="application/json">')[1].split(
            "</script>"
        )[0]
    )
    assert highlights == [
        "A. Researcher",
        "PRJEB1",
    ]  # filled values, longest first, for the highlight layer
    assert "rqHighlight" in page

    sent = []
    monkeypatch.setattr(
        rt_send,
        "send",
        lambda r, kind, text, resolve, template_id: sent.append(
            (r.pk, kind, text, resolve, template_id)
        )
        or rt_send.SendResult(resolve, True),
    )
    send_url = reverse("admin:analysis_requests_analysisrequest_send", args=[req.pk])
    assert admin_client.get(send_url).status_code == 405  # POST only

    response = admin_client.post(
        send_url,
        {
            "kind": "reply",
            "text": "Dear A,",
            "resolve": "1",
            "template": "confirm-private-amplicon",
        },
        follow=True,
    )
    assert sent == [(req.pk, "reply", "Dear A,", True, "confirm-private-amplicon")]
    assert (
        "Reply sent to the requester and the ticket resolved."
        in response.content.decode()
    )

    def refuse(*args, **kwargs):
        raise rt_send.SendError("Nothing to send: the text is empty.")

    monkeypatch.setattr(rt_send, "send", refuse)
    response = admin_client.post(send_url, {"kind": "comment", "text": ""}, follow=True)
    assert "Nothing to send: the text is empty." in response.content.decode()


def test_ena_email_draft_has_study_details_only():
    from urllib.parse import parse_qs, urlparse

    from analysis_requests.request_page import ena_email_url

    url = ena_email_url("PRJEB1", "ERP1", 900201)
    parsed = urlparse(url)
    assert (parsed.scheme, parsed.path) == ("mailto", "ena-brokers@ebi.ac.uk")
    query = parse_qs(parsed.query)
    assert query["subject"] == ["Query about study PRJEB1 / ERP1"]
    assert "study PRJEB1 (ERP1) with MGnify" in query["body"][0]
    assert "(Our ref: RT #900201)" in query["body"][0]


@pytest.mark.django_db
def test_request_page_has_ena_draft_and_no_edit_button(admin_client):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900601, study_accession="PRJEB1", requester_email="a@example.org"
    )
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()
    ena_card = page[page.index('id="ena"') : page.index("<span>MGnify</span>")]
    assert (
        "Draft email to ENA" in ena_card and "mailto:ena-brokers@ebi.ac.uk" in ena_card
    )
    assert "Edit request</a>" not in page
    assert (
        "a%40example.org" not in page.split("mailto:")[1].split('"')[0]
    )  # no requester data in the draft


@pytest.mark.django_db
def test_mark_and_stop_waiting_for_ena(admin_client):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900701, study_accession="PRJEB1", rt_status="open"
    )
    req.requested_analyses.create(analysis_type="amplicon")
    page_url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    url = reverse(
        "admin:analysis_requests_analysisrequest_waiting_for_ena", args=[req.pk]
    )
    assert "Mark waiting for ENA" in admin_client.get(page_url).content.decode()
    assert admin_client.get(url).status_code == 405  # POST only

    page = admin_client.post(url, {"waiting": "1"}, follow=True).content.decode()
    req.refresh_from_db()
    assert (
        req.blocked_on == AnalysisRequest.BlockedOn.ENA
        and req.blocked_since is not None
    )
    assert "Marked as waiting for ENA." in page and "Stop waiting" in page
    assert "Next: Waiting for ENA since" in page
    listed = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_changelist"), {"owner": "all"}
    ).content.decode()
    assert listed.index("Waiting") < listed.index(">#900701<")

    page = admin_client.post(url, {"waiting": "0"}, follow=True).content.decode()
    req.refresh_from_db()
    assert req.blocked_on is None and "No longer waiting for ENA." in page

    # Ending a wait never touches a wait for the requester.
    req.mark_blocked(AnalysisRequest.BlockedOn.REQUESTER)
    admin_client.post(url, {"waiting": "0"})
    req.refresh_from_db()
    assert req.blocked_on == AnalysisRequest.BlockedOn.REQUESTER


@pytest.mark.django_db
@pytest.mark.parametrize(
    "is_private, ena_access, expected",
    [
        (True, "public", "Change to public"),
        (False, "private", "Change to private"),
        (True, "private", None),
        (False, "public", None),
        (True, "not_found", None),
        (True, "", None),  # not checked yet
    ],
)
def test_privacy_suggestion_after_ena_checks(
    admin_client, is_private, ena_access, expected
):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900801,
        study_accession="PRJEB1",
        is_private=is_private,
        ena_access=ena_access,
    )
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()
    if expected:
        assert expected in page and "but the study is" in page
    else:
        assert "Change to p" not in page


@pytest.mark.django_db
def test_change_privacy_in_one_click(admin_client):
    req = AnalysisRequest.objects.create(
        rt_ticket_id=900802,
        study_accession="PRJEB1",
        is_private=True,
        ena_access="public",
        requester_name="A",
    )
    req.requested_analyses.create(analysis_type="amplicon")
    url = reverse("admin:analysis_requests_analysisrequest_set_privacy", args=[req.pk])
    assert admin_client.get(url).status_code == 405  # POST only

    page = admin_client.post(url, {"privacy": "public"}, follow=True).content.decode()
    req.refresh_from_db()
    assert req.is_private is False
    assert "The request is now public." in page and "Change to public" not in page
    assert (
        "tpl: 'confirm-public-amplicon'" in page
    )  # the suggested email follows the new privacy

    admin_client.post(url, {"privacy": "secret"})  # anything else is ignored
    req.refresh_from_db()
    assert req.is_private is False


@pytest.mark.django_db
def test_page_runs_the_ena_checks_itself_when_never_checked(admin_client, monkeypatch):
    from django.utils import timezone

    req = AnalysisRequest.objects.create(rt_ticket_id=900901, study_accession="PRJEB1")
    page_url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    run_url = reverse(
        "admin:analysis_requests_analysisrequest_run_ena_checks", args=[req.pk]
    )

    # No analysis type yet: nothing to check against.
    assert 'id="rq-ena-auto"' not in admin_client.get(page_url).content.decode()

    req.requested_analyses.create(analysis_type="amplicon")
    page = admin_client.get(page_url).content.decode()
    assert (
        f'id="rq-ena-auto" data-url="{run_url}"' in page
        and "Checking the study in ENA" in page
    )

    req.ena_checked_at = (
        timezone.now()
    )  # checked once (even if ENA could not be read): never again on its own
    req.save()
    assert 'id="rq-ena-auto"' not in admin_client.get(page_url).content.decode()


def test_ago_shows_only_the_largest_unit():
    from datetime import timedelta

    from django.utils import timezone

    from analysis_requests.templatetags.request_tags import ago

    now = timezone.now()
    assert ago(now - timedelta(days=4, hours=20)) == "4\xa0days ago"
    assert ago(now - timedelta(days=70)) == "2\xa0months ago"
    assert ago(now - timedelta(hours=3, minutes=5)) == "3\xa0hours ago"
    assert ago(None) == ""


@pytest.mark.django_db
def test_ena_card_says_when_ena_could_not_be_read(admin_client):
    from django.utils import timezone

    req = AnalysisRequest.objects.create(
        rt_ticket_id=901101,
        study_accession="PRJEB1",
        ena_checked_at=timezone.now(),
        ena_error="ENA did not answer in time (it is sometimes slow). Use ↻ to try again.",
    )
    req.requested_analyses.create(
        analysis_type="amplicon",
        ena_checks={"verdict": "ok", "items": [], "eligible": 3, "total": 3},
    )
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()
    assert "ENA did not answer in time" in page
    assert "The results below are from the last time ENA answered." in page
    assert "All checks passed" in page


@pytest.mark.django_db
def test_header_says_mixed_analysis_type_for_several_types(admin_client):
    req = AnalysisRequest.objects.create(rt_ticket_id=901201, study_accession="PRJEB1")
    req.requested_analyses.create(analysis_type="raw_reads")
    url = reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    assert (
        "#901201 · Raw-reads analysis</span>" in admin_client.get(url).content.decode()
    )

    req.requested_analyses.create(analysis_type="assembly")
    page = admin_client.get(url).content.decode()
    assert "#901201 · Mixed analysis type</span>" in page
    assert (
        "Raw-reads analysis + Assembly + analysis" in page
    )  # still listed in the Type row


@pytest.mark.django_db
def test_mgnify_card_lists_this_tpa_and_related_studies(admin_client):
    from analyses.models import Study
    from ena.models import Study as ENAStudy

    ena_study = ENAStudy.objects.create(
        accession="PRJEB1", additional_accessions=["ERP1"], title="Fake"
    )
    this = Study.objects.create(
        ena_study=ena_study, title="This study", ena_accessions=["PRJEB1", "ERP1"]
    )
    tpa_ena = ENAStudy.objects.create(accession="PRJEB9", title="TPA")
    tpa = Study.objects.create(
        ena_study=tpa_ena, title="TPA study", ena_accessions=["PRJEB9"]
    )
    related = Study.objects.create(
        ena_study=ena_study, title="Older MGnify study", ena_accessions=["ERP1-old"]
    )
    Study.objects.create(
        ena_study=tpa_ena, title="Unrelated", ena_accessions=["PRJEB77"]
    )

    req = AnalysisRequest.objects.create(
        rt_ticket_id=901301, study_accession="ERP1", ena_study=ena_study
    )
    req.requested_analyses.create(
        analysis_type="assembly", assemblies_study_accession="PRJEB9"
    )
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()
    card = page[page.index("<span>MGnify") :]
    card = card[
        : (
            card.index("{# ---------- conversation")
            if "{# ----------" in card
            else card.index('id="conversation"')
        )
    ]

    assert "3 studies" in card and "Unrelated" not in card
    assert (
        card.index(this.accession)
        < card.index(tpa.accession)
        < card.index(related.accession)
    )
    assert "this study" in card and "assembly (TPA) study" in card and "related" in card
    assert "0 analyses" in card
    assert reverse("admin:analyses_study_change", args=[this.pk]) in card


@pytest.mark.django_db
def test_mgnify_card_without_studies(admin_client):
    req = AnalysisRequest.objects.create(rt_ticket_id=901302, study_accession="PRJEB5")
    page = admin_client.get(
        reverse("admin:analysis_requests_analysisrequest_page", args=[req.pk])
    ).content.decode()
    assert "No MGnify study for PRJEB5 yet" in page
