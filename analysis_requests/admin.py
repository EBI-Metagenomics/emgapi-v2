"""
Admin for analysis requests. Each request has a page laid out like the agreed RT Helper mockup
(`request_page.py` + `templates/analysis_requests/request_page.html`); the standard form is used to edit.
"""

from django.conf import settings
from django.contrib import admin, messages
from django.shortcuts import get_object_or_404, redirect
from django.template.response import TemplateResponse
from django.urls import path, reverse
from django.utils.html import format_html, format_html_join
from django.views.decorators.http import require_POST
from unfold.admin import ModelAdmin, TabularInline
from unfold.decorators import action, display

from analysis_requests import rt_send
from analysis_requests.ena_checks import run_ena_checks
from analysis_requests.forms import RequestEditForm
from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestFlowRun
from analysis_requests.request_page import page_context
from analysis_requests.requests_list import list_context
from analysis_requests.rt_sync import sync_queue

VERDICT_LABELS = {
    "ok": "Checks passed",
    "warn": "Some checks raised warnings",
    "fail": "Checks failed",
}
LEVEL_MARKS = {"ok": "✓", "info": "i", "warn": "!", "fail": "✗"}


def ena_checks_html(checks: dict | None):
    """The saved check result as a short list: problems first, then passed checks."""
    if not checks:
        return "Not checked yet"
    order = {"fail": 0, "warn": 1, "info": 2, "ok": 3}
    items = [
        i
        for *_, i in sorted(
            (order.get(i["level"], 4), n, i)
            for n, i in enumerate(checks.get("items", []))
        )
    ]
    lines = format_html_join(
        "",
        "<li>{} <b>{}</b> {}</li>",
        ((LEVEL_MARKS.get(i["level"], ""), i["name"], i["text"]) for i in items),
    )
    other = checks.get("other_types") or []
    hint = (
        format_html("<p>This study also has data for: {}</p>", ", ".join(other))
        if other
        else ""
    )
    return format_html(
        "<p><b>{}</b> · {} of {} will be used</p><ul>{}</ul>{}",
        VERDICT_LABELS.get(checks.get("verdict"), checks.get("verdict")),
        checks.get("eligible", 0),
        checks.get("total", 0),
        lines,
        hint,
    )


def run_checks_with_message(
    model_admin, http_request, analysis_request: AnalysisRequest
):
    if not (analysis_request.study_accession or analysis_request.ena_study_id):
        model_admin.message_user(
            http_request,
            f"{analysis_request}: no study accession to check.",
            messages.WARNING,
        )
        return
    results = run_ena_checks(analysis_request)
    summary = (
        ", ".join(f"{t}: {r.verdict}" for t, r in results.items())
        or "no analysis type chosen"
    )
    level = (
        messages.ERROR
        if any(r.verdict == "fail" for r in results.values())
        else messages.SUCCESS
    )
    model_admin.message_user(
        http_request, f"ENA checks for {analysis_request}: {summary}.", level
    )


class RequestedAnalysisInline(TabularInline):
    model = RequestedAnalysis
    extra = 0
    fields = [
        "analysis_type",
        "assemblies_study_accession",
        "finished_email_sent_at",
        "ena_check_results",
    ]
    readonly_fields = ["ena_check_results"]

    @display(description="ENA checks")
    def ena_check_results(self, obj: RequestedAnalysis):
        return ena_checks_html(obj.ena_checks) if obj.pk else "—"


class RequestFlowRunInline(TabularInline):
    model = RequestFlowRun
    extra = 0
    fields = [
        "step",
        "flow_run_id",
        "flow_run_name",
        "state_type",
        "state_name",
        "started_by",
    ]
    readonly_fields = ["state_type", "state_name"]


@admin.register(AnalysisRequest)
class AnalysisRequestAdmin(ModelAdmin):
    list_display = [
        "ticket",
        "study_accession",
        "types",
        "is_private",
        "rt_owner",
        "next_step",
    ]
    list_filter = ["is_private", "blocked_on", "requested_analyses__analysis_type"]
    search_fields = ["=rt_ticket_id", "study_accession", "rt_subject"]
    autocomplete_fields = ["study", "ena_study", "biome"]
    list_display_links = (
        None  # the ticket column links to the request page instead of the edit form
    )
    inlines = [RequestedAnalysisInline]
    readonly_fields = [
        "next_step",
        "ena_access",
        "ena_checked_at",
        "created_at",
        "updated_at",
    ]
    actions = ["run_ena_checks_on_selected"]
    actions_detail = ["open_request_page", "run_ena_checks_detail"]
    fieldsets = [
        (None, {"fields": ["next_step"]}),
        (
            "RT",
            {
                "fields": [
                    "rt_ticket_id",
                    "rt_merged_ticket_ids",
                    "rt_subject",
                    "rt_status",
                    "rt_owner",
                    "rt_synced_at",
                    "rt_parse_warnings",
                ]
            },
        ),
        (
            "Request",
            {
                "fields": [
                    "study_accession",
                    "is_private",
                    "requester_name",
                    "requester_email",
                    "webin_submitter",
                    "requester_notes",
                ]
            },
        ),
        ("Linked records", {"fields": ["ena_study", "study", "biome"]}),
        ("ENA", {"fields": ["ena_access", "ena_checked_at"]}),
        ("Waiting", {"fields": ["blocked_on", "blocked_since", "blocked_note"]}),
        (
            "Conversation",
            {
                "fields": [
                    "last_requester_email_at",
                    "last_staff_reply_at",
                    "requester_email_handled_at",
                    "dismissed_next",
                ]
            },
        ),
        ("Timestamps", {"fields": ["created_at", "updated_at"]}),
    ]

    def get_queryset(self, request):
        return (
            super()
            .get_queryset(request)
            .prefetch_related("requested_analyses__flow_runs")
        )

    def get_urls(self):
        view = self.admin_site.admin_view
        return [
            path(
                "table/",
                view(self.table_view),
                name="analysis_requests_analysisrequest_table",
            ),
            path(
                "sync-rt/",
                view(require_POST(self.sync_rt_queue)),
                name="analysis_requests_analysisrequest_sync_rt",
            ),
            path(
                "<int:pk>/run-ena-checks/",
                view(require_POST(self.run_ena_checks_from_page)),
                name="analysis_requests_analysisrequest_run_ena_checks",
            ),
            path(
                "<int:pk>/send/",
                view(require_POST(self.send_to_rt)),
                name="analysis_requests_analysisrequest_send",
            ),
            path(
                "<int:pk>/page/",
                view(self.request_page),
                name="analysis_requests_analysisrequest_page",
            ),
            path(
                "<int:pk>/edit/",
                view(require_POST(self.edit_request)),
                name="analysis_requests_analysisrequest_edit",
            ),
            path(
                "<int:pk>/set-privacy/",
                view(require_POST(self.set_privacy)),
                name="analysis_requests_analysisrequest_set_privacy",
            ),
            path(
                "<int:pk>/waiting-for-ena/",
                view(require_POST(self.waiting_for_ena)),
                name="analysis_requests_analysisrequest_waiting_for_ena",
            ),
            path(
                "<int:pk>/dismiss-next/",
                view(require_POST(self.dismiss_next)),
                name="analysis_requests_analysisrequest_dismiss_next",
            ),
        ] + super().get_urls()

    def changelist_view(self, request, extra_context=None):
        """The grouped requests list (agreed design). POSTs (bulk actions) still go to the standard changelist."""
        if request.method != "GET":
            return super().changelist_view(request, extra_context)
        return TemplateResponse(
            request,
            "analysis_requests/requests_list.html",
            {
                **self.admin_site.each_context(request),
                **list_context(request.GET, request.user.get_username()),
                "title": "Requests",
                "opts": self.model._meta,
                "sync_url": reverse("admin:analysis_requests_analysisrequest_sync_rt"),
                "table_url": reverse("admin:analysis_requests_analysisrequest_table"),
            },
        )

    def table_view(self, request):
        """The standard Unfold table, for search, sorting and bulk actions."""
        return super().changelist_view(request)

    def sync_rt_queue(self, request):
        """Reads every open ticket of the requests queue from RT (read-only towards RT)."""
        if not settings.EMG_CONFIG.rt.token:
            self.message_user(
                request,
                "RT sync needs an RT token: set EMG_RT__TOKEN for the app.",
                messages.ERROR,
            )
        else:
            result = sync_queue()
            failed = ", ".join(f"#{t}" for t in result.failed)
            self.message_user(
                request,
                f"RT synced: {len(result.created)} new, {len(result.updated)} updated, "
                f"{len(result.unchanged)} unchanged, "
                f"{len(result.skipped)} not analysis requests, {len(result.failed)} failed"
                + (f" ({failed})" if failed else "")
                + ".",
                messages.WARNING if result.failed else messages.SUCCESS,
            )
        return redirect("admin:analysis_requests_analysisrequest_changelist")

    def request_page(self, request, pk, edit_form=None):
        analysis_request = get_object_or_404(
            AnalysisRequest.objects.select_related(
                "study", "ena_study"
            ).prefetch_related("requested_analyses__flow_runs", "messages"),
            pk=pk,
        )
        context = page_context(analysis_request)
        context["edit_form"] = edit_form or RequestEditForm(
            request_obj=analysis_request
        )
        context["edit_open"] = edit_form is not None  # reopened with the errors
        context["edit_post_url"] = reverse(
            "admin:analysis_requests_analysisrequest_edit", args=[pk]
        )
        return TemplateResponse(
            request,
            "analysis_requests/request_page.html",
            {
                **self.admin_site.each_context(request),
                **context,
                "title": f"{context['header_type']} · #{analysis_request.rt_ticket_id}",
                "opts": self.model._meta,
                "original": analysis_request,
                "send_url": reverse(
                    "admin:analysis_requests_analysisrequest_send", args=[pk]
                ),
            },
        )

    def edit_request(self, request, pk):
        """Saves the edit panel of the request page (design V2)."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        form = RequestEditForm(request.POST, request_obj=analysis_request)
        if not form.is_valid():
            return self.request_page(request, pk, edit_form=form)
        changed = form.save()
        self.message_user(
            request,
            f"Saved: {', '.join(changed)}." if changed else "Nothing changed.",
            messages.SUCCESS,
        )
        return redirect("admin:analysis_requests_analysisrequest_page", pk=pk)

    def send_to_rt(self, request, pk):
        """Sends the reply / internal comment written on the request page to RT (the curator clicked Send)."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        kind = request.POST.get("kind", "")
        try:
            result = rt_send.send(
                analysis_request,
                kind,
                request.POST.get("text", ""),
                resolve=request.POST.get("resolve") == "1",
                template_id=request.POST.get("template") or None,
            )
        except rt_send.SendError as e:
            self.message_user(request, str(e), messages.ERROR)
            return redirect(
                reverse("admin:analysis_requests_analysisrequest_page", args=[pk])
                + "#conversation"
            )
        what = (
            "Reply sent to the requester"
            if kind == rt_send.REPLY
            else "Internal comment added"
        )
        extra = " and the ticket resolved" if result.resolved else ""
        if not result.synced:
            extra += ". The conversation here updates on the next RT sync"
        self.message_user(request, f"{what}{extra}.", messages.SUCCESS)
        return redirect(
            reverse("admin:analysis_requests_analysisrequest_page", args=[pk])
            + "#conversation"
        )

    def set_privacy(self, request, pk):
        """Sets the request public or private (the ENA card's suggestion). RT is not changed."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        privacy = request.POST.get("privacy")
        if privacy in ("public", "private"):
            analysis_request.is_private = privacy == "private"
            analysis_request.save(update_fields=["is_private", "updated_at"])
            self.message_user(
                request, f"The request is now {privacy}.", messages.SUCCESS
            )
        return redirect(
            reverse("admin:analysis_requests_analysisrequest_page", args=[pk]) + "#ena"
        )

    def waiting_for_ena(self, request, pk):
        """Marks the request as waiting for the ENA helpdesk (waiting=1), or ends the wait (waiting=0)."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        if request.POST.get("waiting") == "1":
            analysis_request.mark_blocked(AnalysisRequest.BlockedOn.ENA)
            self.message_user(request, "Marked as waiting for ENA.", messages.SUCCESS)
        elif analysis_request.blocked_on == AnalysisRequest.BlockedOn.ENA:
            analysis_request.clear_blocked()
            self.message_user(request, "No longer waiting for ENA.", messages.SUCCESS)
        return redirect(
            reverse("admin:analysis_requests_analysisrequest_page", args=[pk]) + "#ena"
        )

    def dismiss_next(self, request, pk):
        """Hides the "Next: …" note until the next action changes. Ignored if it changed meanwhile."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        current = analysis_request.next_action()
        if request.POST.get("note") == current.note_id:
            analysis_request.dismiss_next(current)
        return redirect("admin:analysis_requests_analysisrequest_page", pk=pk)

    @action(description="Open request page", url_path="open-request-page", icon="forum")
    def open_request_page(self, request, object_id):
        return redirect("admin:analysis_requests_analysisrequest_page", pk=object_id)

    @display(description="Ticket", ordering="rt_ticket_id")
    def ticket(self, obj: AnalysisRequest):
        url = reverse("admin:analysis_requests_analysisrequest_page", args=[obj.pk])
        return format_html('<a href="{}">#{}</a>', url, obj.rt_ticket_id)

    @display(description="Types")
    def types(self, obj: AnalysisRequest):
        return (
            " + ".join(
                a.get_analysis_type_display() for a in obj.requested_analyses.all()
            )
            or "—"
        )

    @display(description="Next")
    def next_step(self, obj: AnalysisRequest):
        if not obj.pk:
            return "—"
        return obj.next_action().label

    @admin.action(description="Run ENA checks on selected requests")
    def run_ena_checks_on_selected(self, request, queryset):
        for analysis_request in queryset:
            run_checks_with_message(self, request, analysis_request)

    @action(description="Run ENA checks", url_path="run-ena-checks", icon="fact_check")
    def run_ena_checks_detail(self, request, object_id):
        analysis_request = get_object_or_404(AnalysisRequest, pk=object_id)
        run_checks_with_message(self, request, analysis_request)
        return redirect(
            reverse("admin:analysis_requests_analysisrequest_page", args=[object_id])
            + "#ena"
        )

    def run_ena_checks_from_page(self, request, pk):
        """The ↻ button of the ENA checks card (read-only towards ENA)."""
        analysis_request = get_object_or_404(AnalysisRequest, pk=pk)
        run_checks_with_message(self, request, analysis_request)
        return redirect(
            reverse("admin:analysis_requests_analysisrequest_page", args=[pk]) + "#ena"
        )


@admin.register(RequestedAnalysis)
class RequestedAnalysisAdmin(ModelAdmin):
    list_display = ["request", "analysis_type", "next_step"]
    list_filter = ["analysis_type"]
    search_fields = ["=request__rt_ticket_id", "request__study_accession"]
    inlines = [RequestFlowRunInline]
    readonly_fields = ["ena_check_results", "ena_checked_at"]
    exclude = ["ena_checks"]

    @display(description="ENA checks")
    def ena_check_results(self, obj: RequestedAnalysis):
        return ena_checks_html(obj.ena_checks) if obj.pk else "—"

    @display(description="Next")
    def next_step(self, obj: RequestedAnalysis):
        return obj.next_action().label
