"""
Admin for analysis requests. Each request has a page laid out like the agreed RT Helper mockup
(`request_page.py` + `templates/analysis_requests/request_page.html`); the standard form is used to edit.
"""

from django.conf import settings
from django.contrib import admin, messages
from django.shortcuts import get_object_or_404, redirect
from django.template.response import TemplateResponse
from django.urls import path, reverse
from django.utils.html import format_html
from django.views.decorators.http import require_POST
from unfold.admin import ModelAdmin, TabularInline
from unfold.decorators import action, display

from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestFlowRun
from analysis_requests.request_page import page_context
from analysis_requests.requests_list import list_context
from analysis_requests.rt_sync import sync_queue


class RequestedAnalysisInline(TabularInline):
    model = RequestedAnalysis
    extra = 0
    fields = ["analysis_type", "assemblies_study_accession", "finished_email_sent_at"]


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
    readonly_fields = ["next_step", "created_at", "updated_at"]
    actions_detail = ["open_request_page"]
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
                "<int:pk>/page/",
                view(self.request_page),
                name="analysis_requests_analysisrequest_page",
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
                f"{len(result.skipped)} not analysis requests, {len(result.failed)} failed"
                + (f" ({failed})" if failed else "")
                + ".",
                messages.WARNING if result.failed else messages.SUCCESS,
            )
        return redirect("admin:analysis_requests_analysisrequest_changelist")

    def request_page(self, request, pk):
        analysis_request = get_object_or_404(
            AnalysisRequest.objects.select_related(
                "study", "ena_study"
            ).prefetch_related("requested_analyses__flow_runs", "messages"),
            pk=pk,
        )
        context = page_context(analysis_request)
        return TemplateResponse(
            request,
            "analysis_requests/request_page.html",
            {
                **self.admin_site.each_context(request),
                **context,
                "title": f"{context['types']} · #{analysis_request.rt_ticket_id}",
                "opts": self.model._meta,
                "original": analysis_request,
            },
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


@admin.register(RequestedAnalysis)
class RequestedAnalysisAdmin(ModelAdmin):
    list_display = ["request", "analysis_type", "next_step"]
    list_filter = ["analysis_type"]
    search_fields = ["=request__rt_ticket_id", "request__study_accession"]
    inlines = [RequestFlowRunInline]

    @display(description="Next")
    def next_step(self, obj: RequestedAnalysis):
        return obj.next_action().label
