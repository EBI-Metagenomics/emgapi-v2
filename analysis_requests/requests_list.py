"""
The requests list, as the agreed RT Helper design: open tickets grouped by what they need (Needs action, Waiting,
Running, Not started, Done), one row per ticket with its next step. The button on each row only opens the request
page; nothing runs from the list.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from django.db.models import Max, QuerySet
from django.urls import reverse

from analysis_requests.models import AnalysisRequest, RequestedAnalysis
from analysis_requests.next_action import URGENCY, ActionKind, ListGroup, NextAction
from analysis_requests.rt_sync import OPEN_STATUSES

# Open in RT, or not read from RT yet (e.g. imported from the extension): RT status unknown.
LISTED_STATUSES = [*OPEN_STATUSES, ""]

GROUP_ORDER = [
    ListGroup.NEEDS_ACTION,
    ListGroup.WAITING,
    ListGroup.RUNNING,
    ListGroup.NOT_STARTED,
    ListGroup.DONE,
]
GROUP_TITLES = {
    ListGroup.NEEDS_ACTION: ("Needs action", "rq-chip-warn"),
    ListGroup.WAITING: ("Waiting", "rq-chip-gray"),
    ListGroup.RUNNING: ("Running", "rq-chip-pub"),
    ListGroup.NOT_STARTED: ("Not started", "rq-chip-gray"),
    ListGroup.DONE: ("Done", "rq-chip-done"),
}

# Row icon per next action: (symbol, css class).
ICONS = {
    ActionKind.FAILED: ("✕", "fail"),
    ActionKind.RUNNING: ("◌", "run"),
    ActionKind.BLOCKED: ("‖", "wait"),
    ActionKind.NOT_STARTED: ("·", "idle"),
    ActionKind.DONE: ("✓", "done"),
}
# Button per next action (label, page anchor). It opens the request page at that card.
BUTTONS = {
    ActionKind.REPLY: ("Reply", "conversation"),
    ActionKind.FAILED: ("Open", ""),
    ActionKind.RESUME: ("Resume", ""),
    ActionKind.NEXT_STEP: ("Start", ""),
    ActionKind.FINALIZE: ("Start", ""),
    ActionKind.EMAIL_FINISHED: ("Write email", "conversation"),
    ActionKind.NOT_STARTED: ("Run checks", "ena"),
    ActionKind.CHOOSE_TYPE: ("Choose type", "edit"),
}

ALL = "all"
ME = "me"


@dataclass
class Row:
    request: AnalysisRequest
    action: NextAction
    icon: str
    icon_css: str
    types: str
    last_activity: Optional[datetime]
    page_url: str
    button: Optional[tuple[str, str]]  # (label, url)


@dataclass
class Group:
    title: str
    css: str
    rows: list[Row]


@dataclass
class Filters:
    owner: str = ALL  # ALL, ME, or an RT owner name
    type: str = ALL
    privacy: str = ALL  # ALL, "public", "private"
    owners: tuple[str, ...] = ()
    me: str = ""  # the RT owner name matching the logged-in user, if any


def read_filters(params, username: str, owners: list[str]) -> Filters:
    me = username if username in owners else ""
    owner = params.get("owner") or (ME if me else ALL)
    if owner == ME and not me:
        owner = ALL
    return Filters(
        owner=owner,
        type=params.get("type") or ALL,
        privacy=params.get("privacy") or ALL,
        owners=tuple(owners),
        me=me,
    )


def open_requests(filters: Filters) -> QuerySet:
    qs = AnalysisRequest.objects.filter(rt_status__in=LISTED_STATUSES)
    owner = filters.me if filters.owner == ME else filters.owner
    if owner != ALL:
        qs = qs.filter(rt_owner=owner)
    if filters.type != ALL:
        qs = qs.filter(requested_analyses__analysis_type=filters.type)
    if filters.privacy != ALL:
        qs = qs.filter(is_private=filters.privacy == "private")
    return (
        qs.distinct()
        .annotate(last_message_at=Max("messages__sent_at"))
        .prefetch_related("requested_analyses__flow_runs")
    )


def _row(request: AnalysisRequest) -> Row:
    action = request.next_action()
    page_url = reverse(
        "admin:analysis_requests_analysisrequest_page", args=[request.pk]
    )
    icon, icon_css = ICONS.get(action.kind, ("›", "next"))
    button = BUTTONS.get(action.kind)
    if button:
        label, anchor = button
        if anchor == "edit":
            url = reverse(
                "admin:analysis_requests_analysisrequest_change", args=[request.pk]
            )
        else:
            url = f"{page_url}#{anchor}" if anchor else page_url
        button = (label, url)
    types = (
        " + ".join(
            a.get_analysis_type_display() for a in request.requested_analyses.all()
        )
        or "—"
    )
    times = [
        t
        for t in (
            getattr(request, "last_message_at", None),
            request.last_requester_email_at,
            request.last_staff_reply_at,
        )
        if t
    ]
    return Row(
        request,
        action,
        icon,
        icon_css,
        types,
        max(times) if times else request.updated_at,
        page_url,
        button,
    )


def grouped_rows(requests) -> list[Group]:
    by_group: dict[ListGroup, list[Row]] = {g: [] for g in GROUP_ORDER}
    for request in requests:
        row = _row(request)
        by_group[row.action.list_group].append(row)
    groups = []
    for g in GROUP_ORDER:
        # most urgent first, then newest activity
        rows = [
            r
            for *_, r in sorted(
                (URGENCY.index(r.action.kind), -_timestamp(r), i, r)
                for i, r in enumerate(by_group[g])
            )
        ]
        if rows:
            title, css = GROUP_TITLES[g]
            groups.append(Group(title, css, rows))
    return groups


def _timestamp(row: Row) -> float:
    return row.last_activity.timestamp() if row.last_activity else 0


def list_context(params, username: str) -> dict:
    owners = sorted(
        o
        for o in set(
            AnalysisRequest.objects.filter(rt_status__in=LISTED_STATUSES).values_list(
                "rt_owner", flat=True
            )
        )
        if o
    )
    filters = read_filters(params, username, owners)
    requests = list(open_requests(filters))
    synced = AnalysisRequest.objects.aggregate(at=Max("rt_synced_at"))["at"]
    whose = {ALL: "", ME: " you own"}.get(filters.owner, f" owned by {filters.owner}")
    return {
        "groups": grouped_rows(requests),
        "count": len(requests),
        "whose": whose,
        "synced_at": synced,
        "filters": filters,
        "type_choices": RequestedAnalysis.AnalysisType.choices,
    }
