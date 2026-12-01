"""
API for analysis requests, for agents and scripts: list and read requests (next step, ENA check results,
conversation) and run the ENA checks.

- Superusers only (Django admin session), and left out of the public API docs: the responses hold requester data.
- No sending: replies and comments go to RT only from the request page, on a curator's click.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from django.shortcuts import get_object_or_404
from ninja import Schema
from ninja_extra import ControllerBase, api_controller, http_get, http_post

from analysis_requests.ena_checks import run_ena_checks
from analysis_requests.models import AnalysisRequest
from analysis_requests.requests_list import grouped_rows
from analysis_requests.rt_sync import OPEN_STATUSES
from emgapiv2.api.auth import DjangoSuperUserAuth


class NextStep(Schema):
    kind: str
    label: str
    attention: bool
    group: str


class RequestSummary(Schema):
    rt_ticket_id: int
    study_accession: str
    analysis_types: list[str]
    is_private: bool
    rt_status: str
    rt_owner: str
    requester_name: str
    next: NextStep
    last_activity: Optional[datetime]


class RequestedAnalysisOut(Schema):
    analysis_type: str
    steps: list[str]
    assemblies_study_accession: str
    ena_checks: Optional[dict]
    ena_checked_at: Optional[datetime]


class MessageOut(Schema):
    kind: str
    author: str
    sent_at: Optional[datetime]
    rt_ticket_id: int
    content: str


class RequestDetail(RequestSummary):
    rt_subject: str
    rt_merged_ticket_ids: list[int]
    rt_parse_warnings: list[str]
    requester_email: str
    webin_submitter: str
    requester_notes: str
    ena_access: str
    ena_study_accession: Optional[str]
    mgnify_study_accession: Optional[str]
    blocked_on: Optional[str]
    analyses: list[RequestedAnalysisOut]
    conversation: list[MessageOut]  # newest first


def _next(request: AnalysisRequest) -> NextStep:
    action = request.next_action()
    return NextStep(
        kind=action.kind.value,
        label=action.label,
        attention=action.attention,
        group=action.list_group.value,
    )


def _summary(request: AnalysisRequest, last_activity=None) -> dict:
    return dict(
        rt_ticket_id=request.rt_ticket_id,
        study_accession=request.study_accession,
        analysis_types=[a.analysis_type for a in request.requested_analyses.all()],
        is_private=request.is_private,
        rt_status=request.rt_status,
        rt_owner=request.rt_owner,
        requester_name=request.requester_name,
        next=_next(request),
        last_activity=last_activity,
    )


@api_controller(
    "analysis-requests",
    auth=[DjangoSuperUserAuth()],
    tags=["Analysis requests (staff)"],
)
class AnalysisRequestController(ControllerBase):
    @http_get(
        "/",
        response=list[RequestSummary],
        include_in_schema=False,
        operation_id="list_analysis_requests",
        summary="Open analysis requests, most urgent first",
    )
    def list_requests(self, owner: Optional[str] = None, group: Optional[str] = None):
        requests = AnalysisRequest.objects.filter(rt_status__in=OPEN_STATUSES)
        if owner:
            requests = requests.filter(rt_owner=owner)
        rows = [
            row
            for g in grouped_rows(
                requests.prefetch_related("requested_analyses__flow_runs")
            )
            for row in g.rows
        ]
        out = [RequestSummary(**_summary(r.request, r.last_activity)) for r in rows]
        return [s for s in out if not group or s.next.group == group]

    @http_get(
        "/{rt_ticket_id}",
        response=RequestDetail,
        include_in_schema=False,
        operation_id="get_analysis_request",
        summary="One analysis request, with ENA check results and the conversation",
    )
    def get_request(self, rt_ticket_id: int):
        request = get_object_or_404(
            AnalysisRequest.objects.select_related("ena_study", "study"),
            rt_ticket_id=rt_ticket_id,
        )
        analyses = list(request.requested_analyses.all())
        return RequestDetail(
            **_summary(request),
            rt_subject=request.rt_subject,
            rt_merged_ticket_ids=request.rt_merged_ticket_ids,
            rt_parse_warnings=request.rt_parse_warnings,
            requester_email=request.requester_email,
            webin_submitter=request.webin_submitter,
            requester_notes=request.requester_notes,
            ena_access=request.ena_access,
            ena_study_accession=(
                request.ena_study.accession if request.ena_study_id else None
            ),
            mgnify_study_accession=(
                request.study.accession if request.study_id else None
            ),
            blocked_on=request.blocked_on,
            analyses=[
                RequestedAnalysisOut(
                    analysis_type=a.analysis_type,
                    steps=a.steps,
                    assemblies_study_accession=a.assemblies_study_accession,
                    ena_checks=a.ena_checks,
                    ena_checked_at=a.ena_checked_at,
                )
                for a in analyses
            ],
            conversation=[
                MessageOut(
                    kind=m.kind,
                    author=m.author,
                    sent_at=m.sent_at,
                    rt_ticket_id=m.rt_ticket_id,
                    content=m.content,
                )
                for m in request.messages.all()
            ],
        )

    @http_post(
        "/{rt_ticket_id}/ena-checks",
        response=list[RequestedAnalysisOut],
        include_in_schema=False,
        operation_id="run_analysis_request_ena_checks",
        summary="Run the ENA checks for a request (read-only towards ENA) and return the results",
    )
    def run_checks(self, rt_ticket_id: int):
        request = get_object_or_404(AnalysisRequest, rt_ticket_id=rt_ticket_id)
        run_ena_checks(request)
        return [
            RequestedAnalysisOut(
                analysis_type=a.analysis_type,
                steps=a.steps,
                assemblies_study_accession=a.assemblies_study_accession,
                ena_checks=a.ena_checks,
                ena_checked_at=a.ena_checked_at,
            )
            for a in request.requested_analyses.all()
        ]
