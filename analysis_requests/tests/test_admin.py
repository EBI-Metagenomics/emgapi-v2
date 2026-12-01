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
