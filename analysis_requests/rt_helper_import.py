"""
Import of the MGnify RT Helper extension's export (Settings → "Export tracked tickets", format
"mgnify-rt-helper-export" v1), to move what the extension knows into the database: the request fields,
analysis type, linked Prefect runs with their last states, TPA study, "finished" email and batch progress.

It only fills what is still empty and adds runs it does not know yet, so it can be run again safely and never
overwrites curators' edits. RT status, owner and the conversation come from the RT sync, not from the export.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from datetime import timezone as dt_timezone
from typing import Optional

from django.db import transaction
from django.utils.dateparse import parse_date, parse_datetime

from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestFlowRun

logger = logging.getLogger(__name__)

EXPORT_FORMAT = "mgnify-rt-helper-export"
SUPPORTED_VERSIONS = {1}

# The extension's names -> ours.
TYPES = {"amplicon": "amplicon", "rawreads": "raw_reads", "assembly": "assembly"}
STEPS = {
    "amplicon": "amplicon",
    "rawreads": "raw_reads",
    "assemble": "assemble",
    "assemblyAnalysis": "assembly_analysis",
    "finalize": "finalize",
}


class ExportFormatError(ValueError): ...


@dataclass
class ImportResult:
    created: list[int] = field(default_factory=list)
    updated: list[int] = field(default_factory=list)
    runs_added: int = 0
    skipped: list[str] = field(
        default_factory=list
    )  # why something was left out (ticket numbers only)


def _when(value) -> Optional[datetime]:
    if not value:
        return None
    text = str(value)
    parsed = parse_datetime(text.replace(" ", "T", 1))
    if parsed is None:
        day = parse_date(text[:10])
        parsed = datetime(day.year, day.month, day.day) if day else None
    if parsed is not None and parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt_timezone.utc)
    return parsed


def _fill(obj, name: str, value):
    if value and not getattr(obj, name):
        setattr(obj, name, value)


def _import_ticket(t: dict, result: ImportResult):
    ticket_id = int(t["ticketId"])
    request = AnalysisRequest.objects.filter(rt_ticket_id=ticket_id).first()
    created = request is None
    if created:
        request = AnalysisRequest(
            rt_ticket_id=ticket_id, is_private=t.get("privacy") == "private"
        )
    _fill(request, "rt_subject", (t.get("subject") or "")[:255])
    _fill(request, "study_accession", t.get("accession"))
    _fill(request, "requester_name", t.get("requesterName"))
    _fill(request, "requester_email", t.get("email"))
    _fill(request, "webin_submitter", t.get("webin"))
    request.save()
    (result.created if created else result.updated).append(ticket_id)

    analysis_type = TYPES.get(t.get("type") or "")
    if not analysis_type:
        if t.get("runs"):
            result.skipped.append(
                f"#{ticket_id}: no analysis type, so its runs were not linked"
            )
        return
    analysis, _ = RequestedAnalysis.objects.get_or_create(
        request=request, analysis_type=analysis_type
    )
    if analysis_type == RequestedAnalysis.AnalysisType.ASSEMBLY:
        _fill(analysis, "assemblies_study_accession", t.get("tpa"))

    finished = [
        _when(at)
        for template, at in (t.get("emails") or {}).items()
        if template.startswith("finished")
    ]
    finished = [f for f in finished if f]
    if finished and not analysis.finished_email_sent_at:
        analysis.finished_email_sent_at = max(finished)

    batch = t.get("batch")
    if batch and analysis_type == RequestedAnalysis.AnalysisType.ASSEMBLY:
        analysis.assembly_batches = {
            "total": int(batch.get("total") or 0),
            "completed": int((batch.get("counts") or {}).get("COMPLETED") or 0),
            "done": bool(batch.get("done")),
            "any_failed": bool(batch.get("anyFailed")),
        }
    analysis.save()

    for run in t.get("runs") or []:
        step = STEPS.get(run.get("step") or "")
        try:
            flow_run_id = uuid.UUID(str(run.get("id")))
        except ValueError:
            result.skipped.append(f"#{ticket_id}: a run without a valid Prefect id")
            continue
        if not step or step not in analysis.steps:
            result.skipped.append(
                f"#{ticket_id}: run {flow_run_id} has step {run.get('step')!r}, not part of {analysis_type}"
            )
            continue
        flow_run, run_created = RequestFlowRun.objects.get_or_create(
            flow_run_id=flow_run_id,
            defaults={
                "requested_analysis": analysis,
                "step": step,
                "state_type": run.get("state") or "",
            },
        )
        if run_created:
            result.runs_added += 1
            started = _when(run.get("createdAt"))
            if (
                started
            ):  # keep the original order: the newest run of a step decides the next action
                RequestFlowRun.objects.filter(pk=flow_run.pk).update(created_at=started)
        elif not flow_run.state_type and run.get("state"):
            flow_run.state_type = run["state"]
            flow_run.save(update_fields=["state_type", "updated_at"])


def import_export(data: dict) -> ImportResult:
    """Imports a parsed export file. Raises ExportFormatError if it is not an RT Helper export."""
    if not isinstance(data, dict) or data.get("format") != EXPORT_FORMAT:
        raise ExportFormatError(
            "Not an MGnify RT Helper export (format field missing or different)."
        )
    if data.get("version") not in SUPPORTED_VERSIONS:
        raise ExportFormatError(
            f"Export version {data.get('version')} is not supported (expected 1)."
        )
    result = ImportResult()
    for t in data.get("tickets") or []:
        if not str(t.get("ticketId") or "").isdigit():
            result.skipped.append("a ticket without a number")
            continue
        with transaction.atomic():
            _import_ticket(t, result)
    logger.info(
        f"RT Helper import: {len(result.created)} created, {len(result.updated)} updated, "
        f"{result.runs_added} runs added, {len(result.skipped)} items skipped"
    )
    return result
