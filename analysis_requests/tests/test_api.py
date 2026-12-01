"""Staff API for analysis requests. Fake requester data only."""

import pytest

from analysis_requests.models import AnalysisRequest, RequestMessage

BASE = "/analysis-requests/"


@pytest.fixture
def requests_data(db):
    a = AnalysisRequest.objects.create(
        rt_ticket_id=900501,
        study_accession="PRJEB1",
        rt_status="open",
        rt_owner="curator",
        requester_name="A. Researcher",
        requester_email="a@example.org",
    )
    a.requested_analyses.create(analysis_type="amplicon")
    RequestMessage.objects.create(
        request=a,
        rt_transaction_id=1,
        rt_ticket_id=900501,
        kind="request",
        author="webform",
        content="form",
    )
    b = AnalysisRequest.objects.create(
        rt_ticket_id=900502,
        study_accession="PRJEB2",
        rt_status="open",
        rt_owner="other",
    )
    AnalysisRequest.objects.create(
        rt_ticket_id=900503, study_accession="PRJEB3", rt_status="resolved"
    )
    return a, b


def test_anonymous_and_non_superusers_are_refused(
    client, requests_data, django_user_model
):
    assert client.get(BASE).status_code == 401
    staff = django_user_model.objects.create_user("staff", is_staff=True)
    client.force_login(staff)
    assert client.get(BASE).status_code == 401


def test_list_detail_and_run_checks(admin_client, requests_data, monkeypatch):
    listed = admin_client.get(BASE).json()
    assert [r["rt_ticket_id"] for r in listed] == [
        900502,
        900501,
    ]  # most urgent first; resolved not listed
    assert listed[0]["next"] == {
        "kind": "choose-type",
        "label": "Choose request type",
        "attention": True,
        "group": "needs-action",
    }
    assert listed[1]["next"]["kind"] == "not-started"
    assert [
        r["rt_ticket_id"] for r in admin_client.get(BASE, {"owner": "curator"}).json()
    ] == [900501]

    detail = admin_client.get(f"{BASE}900501").json()
    assert detail["requester_email"] == "a@example.org"
    assert detail["analyses"][0]["steps"] == ["amplicon"]
    assert detail["conversation"][0]["content"] == "form"
    assert admin_client.get(f"{BASE}1").status_code == 404

    from analysis_requests import ena_checks
    from analysis_requests.tests.test_ena_checks import run, study_data

    monkeypatch.setattr(
        ena_checks,
        "fetch_ena_data",
        lambda acc, with_assemblies=False: study_data(
            [run(library_strategy="AMPLICON")]
        ),
    )
    checked = admin_client.post(f"{BASE}900501/ena-checks").json()
    assert checked[0]["ena_checks"]["verdict"] == "ok"


def test_hidden_from_public_docs(client):
    schema = client.get("/openapi.json").json()
    assert not any(path.startswith("/analysis-requests") for path in schema["paths"])
