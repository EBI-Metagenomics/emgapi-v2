"""
What the request page shows, as plain values for the template (`analysis_requests/request_page.html`).

Layout agreed from the RT Helper mockups (design P1): a dismissable "Next: …" note on top; request info on the
left (ticket card with the analysis type as its title, then MGnify); the conversation on the right, newest first,
with the reply / internal comment box on top. ENA checks and Prefect cards come later.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional
from urllib.parse import quote

from django.conf import settings
from django.urls import reverse

from analysis_requests.email_templates import TEMPLATES, default_template, render
from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestMessage
from analysis_requests.next_action import ActionKind, ListGroup, NextAction
from analysis_requests.rt_parsing import parse_request_form, strip_quoted

# One explaining line under the "Next: …" title (as in the extension's NEXT_DETAIL).
NEXT_DETAIL = {
    ActionKind.REPLY: "The requester wrote after our last reply. Reply, or dismiss if it needs no answer.",
    ActionKind.CHOOSE_TYPE: "Choose the analysis type with Edit.",
    ActionKind.NOT_STARTED: "Check the ENA results, send the confirmation email, then start the first step in Prefect.",
    ActionKind.RESUME: "The run is paused and waits for input. Resume it in Prefect.",
    ActionKind.FAILED: "Check the logs in Prefect, then retry there or start a new run.",
    ActionKind.RUNNING: "Nothing needs you until the run finishes.",
    ActionKind.NEXT_STEP: "Send the progress email, then start the next step in Prefect.",
    ActionKind.FINALIZE: "All batches finished. Start Finalize in Prefect.",
    ActionKind.EMAIL_FINISHED: "Send the results email and resolve the ticket.",
}

# Status chip on the ticket card: (label, css class) per list group.
GROUP_CHIPS = {
    ListGroup.NEEDS_ACTION: ("Needs action", "rq-chip-warn"),
    ListGroup.WAITING: ("Waiting", "rq-chip-gray"),
    ListGroup.RUNNING: ("Running", "rq-chip-run"),
    ListGroup.NOT_STARTED: ("Not started", "rq-chip-gray"),
    ListGroup.DONE: ("Done", "rq-chip-done"),
}


def format_request_form(text: str) -> str:
    """
    The web form arrives as one line ("Study accession: X;Public;…"). Shown in three lines, as in the mockups:
    study, privacy and type; requester and Webin; notes. Other messages are shown as they are.
    """
    form = parse_request_form(text)
    if not form.recognised:
        return text.strip()
    first = [f"Study accession: {form.accession or form.mgys or '—'}"]
    if form.privacy:
        first.append(form.privacy.capitalize())
    first.append(f"Analysis type: {form.analysis_type or '—'}")
    second = f"Requester name: {form.requester_name or '—'}" + (
        f" · {form.webin}" if form.webin else ""
    )
    return "\n".join(
        ["; ".join(first), second, f"Additional notes: {form.notes.strip() or '—'}"]
    )


VERDICT_TITLES = {
    "ok": "All checks passed",
    "warn": "Some checks raised warnings",
    "fail": "Checks failed",
}
LEVEL_MARKS = {"ok": "✓", "info": "i", "warn": "!", "fail": "✕"}


def _plural(n: int, word: str) -> str:
    return f"{n} {word}{'' if n == 1 else 's'}"


def ena_card(request: AnalysisRequest, analyses) -> dict:
    """The ENA checks card: one section per analysis type, problems first, successful checks folded."""
    sections = []
    for a in analyses:
        checks = a.ena_checks
        if not checks:
            continue
        items = [
            dict(i, mark=LEVEL_MARKS.get(i["level"], ""))
            for i in checks.get("items", [])
        ]
        problems = [i for i in items if i["level"] in ("warn", "fail")]
        ok_items = [i for i in items if i["level"] not in ("warn", "fail")]
        fails = sum(1 for i in problems if i["level"] == "fail")
        warns = len(problems) - fails
        counts = [_plural(fails, "failure")] if fails else []
        counts += [_plural(warns, "warning")] if warns else []
        counts += [
            f"{len(ok_items)} successful check{'' if len(ok_items) == 1 else 's'}"
        ]
        noun = (
            "assemblies"
            if a.analysis_type == RequestedAnalysis.AnalysisType.ASSEMBLY_ANALYSIS
            else "runs"
        )
        verb = (
            "assembled"
            if a.analysis_type == RequestedAnalysis.AnalysisType.ASSEMBLY
            else "analysed"
        )
        usage = f"{checks.get('eligible', 0)} of {checks.get('total', 0)} {noun} will be {verb}"
        other = [
            RequestedAnalysis.AnalysisType(t).label
            for t in checks.get("other_types") or []
        ]
        sections.append(
            {
                "type": a.get_analysis_type_display(),
                "verdict": checks.get("verdict", "fail"),
                "title": VERDICT_TITLES.get(checks.get("verdict"), "Checks failed"),
                "summary": f"{', '.join(counts)} · {usage}",
                "problems": problems,
                "ok_items": ok_items,
                "other_types": other,
                "suggest": checks.get("suggest") or {},
            }
        )
    return {
        "sections": sections,
        "several_types": len(sections) > 1,
        "checked_at": request.ena_checked_at,
        "error": request.ena_error,
        "study_title": request.ena_study.title if request.ena_study_id else "",
        "not_found": request.ena_access == AnalysisRequest.ENAAccess.NOT_FOUND,
        "run_url": reverse(
            "admin:analysis_requests_analysisrequest_run_ena_checks", args=[request.pk]
        ),
        # Never checked: the page runs the checks itself when it opens (read-only towards ENA).
        "auto_run": not request.ena_checked_at
        and bool(request.study_accession or request.ena_study_id)
        and bool(analyses),
        "privacy_fix": privacy_fix(request),
        "waiting": request.blocked_on == AnalysisRequest.BlockedOn.ENA,
        "waiting_since": request.blocked_since,
        "waiting_url": reverse(
            "admin:analysis_requests_analysisrequest_waiting_for_ena", args=[request.pk]
        ),
    }


def privacy_fix(request: AnalysisRequest) -> Optional[dict]:
    """
    When the last ENA check found the study public but the request says private (or the other way round): what to
    suggest. The curator applies it with one click; nothing changes on its own, and RT is not touched.
    """
    if request.ena_access not in (
        AnalysisRequest.ENAAccess.PUBLIC,
        AnalysisRequest.ENAAccess.PRIVATE,
    ):
        return None
    in_ena = request.ena_access  # "public" | "private"
    requested = "private" if request.is_private else "public"
    if in_ena == requested:
        return None
    return {
        "requested": requested,
        "in_ena": in_ena,
        "label": f"Change to {in_ena}",
        "url": reverse(
            "admin:analysis_requests_analysisrequest_set_privacy", args=[request.pk]
        ),
    }


ENA_BROKERS = "ena-brokers@ebi.ac.uk"


def ena_email_url(accession: str, secondary: Optional[str], ticket_id: int) -> str:
    """
    mailto: link drafting an email to the ENA helpdesk about the study (as `enaEmail` in the extension).
    Study metadata only, never requester data; the problem itself is written in the mail client.
    """
    study = f"{accession} ({secondary})" if secondary else accession
    subject = f"Query about study {accession}" + (
        f" / {secondary}" if secondary else ""
    )
    body = (
        "Dear ENA team,\n\n"
        f"We have received a request to process study {study} with MGnify, and have come across the following issue:\n\n\n\n"
        "Could you please look into this?\n\n"
        "Many thanks,\nMGnify team\nEuropean Bioinformatics Institute (EMBL-EBI)\n"
        f"(Our ref: RT #{ticket_id})"
    )
    return f"mailto:{ENA_BROKERS}?subject={quote(subject)}&body={quote(body)}"


def template_values(request: AnalysisRequest, analyses) -> dict:
    """Values for the email templates; missing ones stay as [[...]] in the text."""
    checked = {a.analysis_type: (a.ena_checks or {}) for a in analyses}
    runs = next(
        (
            c.get("eligible")
            for t, c in checked.items()
            if t != "assembly_analysis" and c
        ),
        None,
    )
    assemblies = (checked.get("assembly_analysis") or {}).get("eligible")
    tpa = next(
        (
            a.assemblies_study_accession
            for a in analyses
            if a.assemblies_study_accession
        ),
        None,
    )
    return {
        "name": request.requester_name,
        "accession": request.study_accession,
        "run_count": runs,
        "assembly_count": assemblies,
        "tpa_project": tpa,
        "mgys": request.study.accession if request.study_id else None,
    }


def composer(request: AnalysisRequest, analyses, action: NextAction) -> dict:
    """Templates for the reply box (rendered here, picked in the page) and the one to suggest."""
    if action.kind == ActionKind.EMAIL_FINISHED:
        stage = "finished"
    elif action.kind == ActionKind.NEXT_STEP and action.step == "assembly_analysis":
        stage = "assembled"
    else:
        stage = "confirm"
    first_type = analyses[0].analysis_type if analyses else None
    values = template_values(request, analyses)
    groups: dict[str, list] = {}
    for t in TEMPLATES.values():
        groups.setdefault(t.group, []).append(
            {"id": t.id, "label": t.label, "resolve": t.resolve}
        )
    return {
        "groups": groups,
        "texts": {t_id: render(t_id, values) for t_id in TEMPLATES},
        # Filled-in values, highlighted in the reply box wherever they appear (as whole words).
        "highlights": sorted(
            {
                str(v)
                for v in values.values()
                if v not in (None, "") and len(str(v)) >= 2
            },
            key=len,
            reverse=True,
        ),
        "resolve": {t.id: t.resolve for t in TEMPLATES.values()},
        "suggested": default_template(first_type, request.is_private, stage),
    }


@dataclass
class Message:
    kind: str  # RequestMessage.Kind
    who: str
    verb: str  # "wrote", "replied by email", …
    sent_at: Optional[datetime]
    text: str
    on_ticket: Optional[
        int
    ]  # set when the message came from a ticket merged into this one

    @property
    def is_comment(self) -> bool:
        return self.kind == RequestMessage.Kind.COMMENT

    @property
    def is_ours(self) -> bool:
        return self.kind == RequestMessage.Kind.TO_REQUESTER

    @property
    def initials(self) -> str:
        if self.is_ours:
            return "MG"
        words = [w for w in self.who.replace(".", " ").split() if w[:1].isalpha()]
        if len(words) == 1:  # a user name such as "sonya": SO
            return words[0][:2].upper()
        return "".join(w[0] for w in words[:2]).upper() or "?"


def _message(m: RequestMessage, request: AnalysisRequest) -> Message:
    requester = request.requester_name or m.author or "Requester"
    if m.kind == RequestMessage.Kind.TO_REQUESTER:
        who, verb, text = (
            f"MGnify team ({m.author})" if m.author else "MGnify team",
            (
                f"replied by email to {request.requester_name}"
                if request.requester_name
                else "replied by email"
            ),
            strip_quoted(m.content),
        )
    elif m.kind == RequestMessage.Kind.COMMENT:
        who, verb, text = (
            m.author or "Curator",
            "internal comment",
            strip_quoted(m.content),
        )
    elif m.kind == RequestMessage.Kind.REQUEST:
        who, verb, text = (
            requester,
            "wrote",
            format_request_form(m.content),
        )
    else:
        who, verb, text = requester, "wrote", strip_quoted(m.content)
    on_ticket = m.rt_ticket_id if m.rt_ticket_id != request.rt_ticket_id else None
    return Message(m.kind, who, verb, m.sent_at, text, on_ticket)


def page_context(request: AnalysisRequest) -> dict:
    analyses = list(request.requested_analyses.all())
    types = (
        " + ".join(a.get_analysis_type_display() for a in analyses)
        or "Analysis type not chosen"
    )
    action: NextAction = request.next_action()
    show_note = action.kind != ActionKind.DONE and not request.is_next_dismissed(action)
    detail = NEXT_DETAIL.get(action.kind, "")
    if action.kind == ActionKind.BLOCKED and request.blocked_note:
        detail = request.blocked_note

    conversation = [_message(m, request) for m in request.messages.all()]
    opened = min(
        (m.sent_at for m in conversation if m.sent_at), default=request.created_at
    )
    chip_label, chip_class = GROUP_CHIPS[action.list_group]
    accession = request.study_accession or (
        request.ena_study.accession if request.ena_study_id else ""
    )
    ena_prefix = str(settings.EMG_CONFIG.ena.browser_view_url_prefix).rstrip("/")

    return {
        "req": request,
        "types": types,
        "next": action,
        "next_detail": detail,
        "show_next_note": show_note,
        "status_chip": {"label": chip_label, "css": chip_class},
        "opened": opened,
        "accession": accession,
        "ena_url": f"{ena_prefix}/{accession}" if accession else "",
        "secondary_accessions": (
            request.ena_study.additional_accessions if request.ena_study_id else []
        ),
        "ena": ena_card(request, analyses),
        "composer": composer(request, analyses, action),
        "mgnify_study": request.study,
        "mgnify_study_url": (
            reverse("admin:analyses_study_change", args=[request.study_id])
            if request.study_id
            else ""
        ),
        "conversation": conversation,  # not "messages": that would hide Django's admin messages
        "ena_email_url": (
            ena_email_url(
                accession,
                (
                    (request.ena_study.additional_accessions or [None])[0]
                    if request.ena_study_id
                    else None
                ),
                request.rt_ticket_id,
            )
            if accession
            else ""
        ),
        "edit_url": reverse(
            "admin:analysis_requests_analysisrequest_change", args=[request.pk]
        ),
        "dismiss_url": reverse(
            "admin:analysis_requests_analysisrequest_dismiss_next", args=[request.pk]
        ),
    }
