"""
Plain admin for analysis requests, so the data can be seen and edited while the request page
(info left, conversation right, "Next: …" note on top) is being built.
"""

from django.contrib import admin
from unfold.admin import ModelAdmin, TabularInline
from unfold.decorators import display

from analysis_requests.models import AnalysisRequest, RequestedAnalysis, RequestFlowRun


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
        "rt_ticket_id",
        "study_accession",
        "types",
        "is_private",
        "rt_owner",
        "next_step",
    ]
    list_filter = ["is_private", "blocked_on", "requested_analyses__analysis_type"]
    search_fields = ["=rt_ticket_id", "study_accession", "rt_subject"]
    autocomplete_fields = ["study", "ena_study", "biome"]
    inlines = [RequestedAnalysisInline]
    readonly_fields = ["next_step", "created_at", "updated_at"]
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
