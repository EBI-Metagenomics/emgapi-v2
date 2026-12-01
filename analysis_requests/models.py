"""
Analysis requests: what the MGnify RT Helper extension keeps per RT ticket.
- AnalysisRequest: one per RT ticket (the surviving number after merges). The requested study, privacy,
  requester details from the request form, RT state, and the "waiting for" / "new email" state.
- RequestedAnalysis: one per analysis type of a request (a study with mixed data can need more than one).
- RequestFlowRun: a Prefect flow run started for one step of a requested analysis.
Requester name, email and Webin account are personal data. They stay in this database and in RT: never put them
in Prefect parameters or tags, ENA or MGnify requests, URLs or logs.
"""

from __future__ import annotations

import os
from typing import Optional

from django.conf import settings
from django.contrib.postgres.fields import ArrayField
from django.db import models
from django.utils import timezone

import ena.models
from analyses.base_models.base_models import TimeStampedModel
from analyses.models import Biome, Study
from analysis_requests.next_action import (
    BatchSummary,
    NextAction,
    RunState,
    analysis_next_action,
    request_next_action,
)


class AnalysisRequest(TimeStampedModel):
    class BlockedOn(models.TextChoices):
        ENA = "ena", "ENA helpdesk"
        REQUESTER = "requester", "Requester"

    class ENAAccess(models.TextChoices):
        PUBLIC = "public", "Public"
        PRIVATE = "private", "Private (DCC login)"
        NOT_FOUND = "not_found", "Not found"

    # --- RT ---
    rt_ticket_id = models.PositiveIntegerField(
        unique=True,
        help_text="RT ticket number (the surviving one, if tickets were merged).",
    )
    rt_merged_ticket_ids = ArrayField(
        models.PositiveIntegerField(),
        default=list,
        blank=True,
        help_text="Ticket numbers merged into this ticket in RT.",
    )
    rt_subject = models.CharField(max_length=255, blank=True)
    rt_status = models.CharField(
        max_length=20, blank=True, help_text="RT status: new, open, stalled, resolved…"
    )
    rt_owner = models.CharField(max_length=100, blank=True)
    rt_synced_at = models.DateTimeField(null=True, blank=True)
    rt_parse_warnings = ArrayField(
        models.TextField(),
        default=list,
        blank=True,
        help_text="Problems found when reading the ticket, e.g. the subject and the form give different studies.",
    )

    # --- What was requested (from the request form) ---
    study_accession = models.CharField(
        max_length=20,
        blank=True,
        help_text="Study accession as requested (PRJ… or ERP/SRP/DRP…). Empty if the ticket does not give one.",
    )
    is_private = models.BooleanField(default=False)
    requester_name = models.CharField(max_length=200, blank=True)
    requester_email = models.EmailField(blank=True)
    webin_submitter = models.CharField(max_length=25, blank=True)
    requester_notes = models.TextField(blank=True)

    # --- Linked records ---
    ena_study = models.ForeignKey(
        ena.models.Study,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="analysis_requests",
    )
    study = models.ForeignKey(
        Study,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="analysis_requests",
        help_text="MGnify study, once it exists.",
    )
    biome = models.ForeignKey(Biome, on_delete=models.SET_NULL, null=True, blank=True)

    # --- ENA checks (analysis_requests.ena_checks); results per analysis type are on RequestedAnalysis ---
    ena_access = models.CharField(
        max_length=20,
        choices=ENAAccess.choices,
        blank=True,
        help_text="How the study was found in ENA at the last check.",
    )
    ena_checked_at = models.DateTimeField(null=True, blank=True)

    # --- Waiting on someone else (backlog item 4) ---
    blocked_on = models.CharField(
        max_length=20, choices=BlockedOn.choices, null=True, blank=True
    )
    blocked_since = models.DateTimeField(null=True, blank=True)
    blocked_note = models.TextField(
        blank=True, help_text="Why, e.g. the ENA helpdesk ticket number."
    )

    # --- Conversation state (backlog item 5) ---
    last_requester_email_at = models.DateTimeField(null=True, blank=True)
    last_staff_reply_at = models.DateTimeField(null=True, blank=True)
    requester_email_handled_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text='Set by "Mark as handled" for emails needing no reply.',
    )

    # --- Page state ---
    dismissed_next = models.CharField(
        max_length=255,
        blank=True,
        help_text='Which "Next: …" note was dismissed; it shows again when the next action changes.',
    )

    class Meta:
        ordering = ["-updated_at"]
        indexes = [models.Index(fields=["study_accession"])]

    def __str__(self):
        return f"#{self.rt_ticket_id} · {self.study_accession}"

    # --- conversation ---

    @property
    def has_new_requester_email(self) -> bool:
        """True if the requester wrote after our last reply and after the last "Mark as handled"."""
        if not self.last_requester_email_at:
            return False
        answered = [
            t for t in (self.last_staff_reply_at, self.requester_email_handled_at) if t
        ]
        return not answered or self.last_requester_email_at > max(answered)

    def record_requester_email(self, at: Optional[timezone.datetime] = None, save=True):
        """A new email from the requester also ends a wait for the requester."""
        at = at or timezone.now()
        if not self.last_requester_email_at or at > self.last_requester_email_at:
            self.last_requester_email_at = at
        if self.blocked_on == self.BlockedOn.REQUESTER:
            self.clear_blocked(save=False)
        if save:
            self.save()

    def record_staff_reply(self, at: Optional[timezone.datetime] = None, save=True):
        at = at or timezone.now()
        if not self.last_staff_reply_at or at > self.last_staff_reply_at:
            self.last_staff_reply_at = at
        if save:
            self.save()

    def mark_requester_email_handled(self, save=True):
        self.requester_email_handled_at = timezone.now()
        if save:
            self.save()

    # --- blocked ---

    def mark_blocked(self, on: str, note: str = "", save=True):
        self.blocked_on = on
        self.blocked_since = timezone.now()
        self.blocked_note = note
        if save:
            self.save()

    def clear_blocked(self, save=True):
        self.blocked_on = None
        self.blocked_since = None
        self.blocked_note = ""
        if save:
            self.save()

    # --- next action ---

    def next_action(
        self, batches: Optional[dict[int, BatchSummary]] = None
    ) -> NextAction:
        """
        :param batches: assembly-analysis batch progress per RequestedAnalysis id, where known.
        """
        batches = batches or {}
        analyses = list(self.requested_analyses.all())
        return request_next_action(
            [
                (a.get_analysis_type_display(), a.next_action(batches.get(a.pk)))
                for a in analyses
            ],
            has_new_requester_email=self.has_new_requester_email,
            blocked_on=self.blocked_on,
            blocked_since=self.blocked_since,
        )

    def dismiss_next(self, action: NextAction, save=True):
        self.dismissed_next = action.note_id
        if save:
            self.save(update_fields=["dismissed_next", "updated_at"])

    def is_next_dismissed(self, action: NextAction) -> bool:
        return bool(self.dismissed_next) and self.dismissed_next == action.note_id


class RequestedAnalysis(TimeStampedModel):
    class AnalysisType(models.TextChoices):
        AMPLICON = "amplicon", "Amplicon analysis"
        RAW_READS = "raw_reads", "Raw-reads analysis"
        ASSEMBLY = "assembly", "Assembly + analysis"
        ASSEMBLY_ANALYSIS = (
            "assembly_analysis",
            "Assembly analysis (existing assemblies)",
        )

    class Step(models.TextChoices):
        AMPLICON = "amplicon", "Amplicon analysis"
        RAW_READS = "raw_reads", "Raw-reads analysis"
        ASSEMBLE = "assemble", "Assembly"
        ASSEMBLY_ANALYSIS = "assembly_analysis", "Assembly analysis"
        FINALIZE = "finalize", "Finalize"

    STEPS: dict[str, list[str]] = {
        AnalysisType.AMPLICON: [Step.AMPLICON],
        AnalysisType.RAW_READS: [Step.RAW_READS],
        AnalysisType.ASSEMBLY: [Step.ASSEMBLE, Step.ASSEMBLY_ANALYSIS, Step.FINALIZE],
        AnalysisType.ASSEMBLY_ANALYSIS: [Step.ASSEMBLY_ANALYSIS, Step.FINALIZE],
    }

    request = models.ForeignKey(
        AnalysisRequest, on_delete=models.CASCADE, related_name="requested_analyses"
    )
    analysis_type = models.CharField(max_length=30, choices=AnalysisType.choices)
    assemblies_study_accession = models.CharField(
        max_length=20,
        blank=True,
        help_text="Study holding the assemblies to analyse: the TPA study made by our assembly, "
        "or the study with existing assemblies.",
    )
    finished_email_sent_at = models.DateTimeField(null=True, blank=True)
    ena_checks = models.JSONField(
        null=True,
        blank=True,
        help_text="Last ENA check for this type: verdict, items, runs eligible, suggestions.",
    )
    ena_checked_at = models.DateTimeField(null=True, blank=True)
    assembly_batches = models.JSONField(
        null=True,
        blank=True,
        help_text='Last known progress of the assembly-analysis batches: {"total", "completed", "done", "any_failed"}.',
    )

    class Meta:
        ordering = ["created_at"]
        verbose_name_plural = "requested analyses"
        constraints = [
            models.UniqueConstraint(
                fields=["request", "analysis_type"],
                name="unique_analysis_type_per_request",
            )
        ]

    def __str__(self):
        return f"{self.request} · {self.get_analysis_type_display()}"

    @property
    def steps(self) -> list[str]:
        return [str(s) for s in self.STEPS.get(self.analysis_type, [])]

    def latest_runs(self) -> dict[str, RequestFlowRun]:
        """Newest flow run per step. Uses `.all()` so a `prefetch_related("flow_runs")` is reused."""
        latest: dict[str, RequestFlowRun] = {}
        for run in self.flow_runs.all():
            current = latest.get(run.step)
            if current is None or (run.created_at, run.pk) > (
                current.created_at,
                current.pk,
            ):
                latest[run.step] = run
        return latest

    def latest_run_states(self) -> dict[str, RunState]:
        return {
            step: RunState(step, run.state_type, run.state_name)
            for step, run in self.latest_runs().items()
            if step in self.steps
        }

    def stored_batch_summary(self) -> Optional[BatchSummary]:
        b = self.assembly_batches
        if not b:
            return None
        return BatchSummary(
            total=int(b.get("total", 0)),
            completed=int(b.get("completed", 0)),
            done=bool(b.get("done")),
            any_failed=bool(b.get("any_failed")),
        )

    def next_action(self, batch: Optional[BatchSummary] = None) -> NextAction:
        """:param batch: live batch progress; without it, the last stored progress is used."""
        return analysis_next_action(
            self.steps,
            self.latest_run_states(),
            batch=batch or self.stored_batch_summary(),
            finished_email_sent=self.finished_email_sent_at is not None,
        )


class RequestFlowRun(TimeStampedModel):
    requested_analysis = models.ForeignKey(
        RequestedAnalysis, on_delete=models.CASCADE, related_name="flow_runs"
    )
    step = models.CharField(max_length=30, choices=RequestedAnalysis.Step.choices)
    flow_run_id = models.UUIDField(unique=True)
    flow_run_name = models.CharField(max_length=100, blank=True)
    state_type = models.CharField(
        max_length=20, blank=True, help_text="Latest known Prefect state type."
    )
    state_name = models.CharField(max_length=100, blank=True)
    state_checked_at = models.DateTimeField(null=True, blank=True)
    started_by = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, null=True, blank=True
    )

    class Meta:
        ordering = ["created_at"]

    def __str__(self):
        return f"{self.get_step_display()} · {self.flow_run_name or self.flow_run_id}"

    @property
    def prefect_link(self) -> str:
        return f"{os.getenv('PREFECT_UI_URL', '').rstrip('/')}/runs/flow-run/{self.flow_run_id}"


class RequestMessage(TimeStampedModel):
    """
    One message in the ticket's conversation, copied from RT by the sync: the request form, emails both ways,
    and internal comments. Message text is personal data, like the requester fields: it stays in this database
    and in RT.
    """

    class Kind(models.TextChoices):
        REQUEST = "request", "New ticket"  # RT "Create": usually the request form
        FROM_REQUESTER = "from_requester", "Email from requester"
        TO_REQUESTER = "to_requester", "Reply to requester"
        COMMENT = "comment", "Internal comment"

    request = models.ForeignKey(
        AnalysisRequest, on_delete=models.CASCADE, related_name="messages"
    )
    rt_transaction_id = models.PositiveIntegerField(unique=True)
    rt_ticket_id = models.PositiveIntegerField(
        help_text="Ticket the message was made on (differs for tickets merged into this one)."
    )
    kind = models.CharField(max_length=20, choices=Kind.choices)
    author = models.CharField(max_length=200, blank=True)
    sent_at = models.DateTimeField(null=True, blank=True)
    content = models.TextField(blank=True)

    class Meta:
        ordering = ["-sent_at", "-rt_transaction_id"]

    def __str__(self):
        return f"{self.get_kind_display()} on #{self.rt_ticket_id} ({self.sent_at:%Y-%m-%d})"
