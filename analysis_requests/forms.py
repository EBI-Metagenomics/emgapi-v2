"""
The request page's edit panel (design V2): the fields a curator corrects, in one form. RT fields are not here:
the RT sync owns them.
"""

from __future__ import annotations

from django import forms
from django.db import transaction

from analysis_requests.models import AnalysisRequest, RequestedAnalysis
from analysis_requests.rt_parsing import is_study_accession

NOBODY = "nobody"
ASSEMBLY_TYPES = {
    RequestedAnalysis.AnalysisType.ASSEMBLY,
    RequestedAnalysis.AnalysisType.ASSEMBLY_ANALYSIS,
}


class RequestEditForm(forms.Form):
    study_accession = forms.CharField(max_length=20, required=False)
    privacy = forms.ChoiceField(choices=[("public", "Public"), ("private", "Private")])
    analysis_types = forms.MultipleChoiceField(
        choices=RequestedAnalysis.AnalysisType.choices, required=False
    )
    assemblies_study_accession = forms.CharField(max_length=20, required=False)
    requester_name = forms.CharField(max_length=200, required=False)
    requester_email = forms.EmailField(required=False)
    webin_submitter = forms.CharField(max_length=25, required=False)
    requester_notes = forms.CharField(required=False, widget=forms.Textarea)
    waiting_for = forms.ChoiceField(
        choices=[
            (NOBODY, "Nobody"),
            (AnalysisRequest.BlockedOn.ENA, "ENA"),
            (AnalysisRequest.BlockedOn.REQUESTER, "Requester"),
        ]
    )
    waiting_note = forms.CharField(required=False)

    def __init__(self, *args, request_obj: AnalysisRequest, **kwargs):
        self.request_obj = request_obj
        analyses = list(request_obj.requested_analyses.all())
        initial = {
            "study_accession": request_obj.study_accession,
            "privacy": "private" if request_obj.is_private else "public",
            "analysis_types": [a.analysis_type for a in analyses],
            "assemblies_study_accession": next(
                (
                    a.assemblies_study_accession
                    for a in analyses
                    if a.assemblies_study_accession
                ),
                "",
            ),
            "requester_name": request_obj.requester_name,
            "requester_email": request_obj.requester_email,
            "webin_submitter": request_obj.webin_submitter,
            "requester_notes": request_obj.requester_notes,
            "waiting_for": request_obj.blocked_on or NOBODY,
            "waiting_note": request_obj.blocked_note,
        }
        super().__init__(*args, initial=initial, **kwargs)
        # Types with Prefect runs cannot be removed here, so runs never lose their request.
        self.locked_types = {a.analysis_type for a in analyses if a.flow_runs.exists()}

    def clean_study_accession(self):
        value = self.cleaned_data["study_accession"].strip()
        if value and not is_study_accession(value):
            raise forms.ValidationError(
                "Use a study accession such as PRJEB12345 or ERP123456."
            )
        return value

    def clean_assemblies_study_accession(self):
        value = self.cleaned_data["assemblies_study_accession"].strip()
        if value and not is_study_accession(value):
            raise forms.ValidationError("Use a study accession such as PRJEB12345.")
        return value

    def clean_analysis_types(self):
        chosen = set(self.cleaned_data["analysis_types"])
        kept_out = self.locked_types - chosen
        if kept_out:
            names = ", ".join(
                RequestedAnalysis.AnalysisType(t).label for t in sorted(kept_out)
            )
            raise forms.ValidationError(
                f"{names} has Prefect runs and cannot be removed here."
            )
        return sorted(chosen)

    def type_options(self):
        """For the template: each type with whether it is chosen and whether it can be removed."""
        chosen = set(self["analysis_types"].value() or [])
        return [
            {
                "value": v,
                "label": label,
                "chosen": v in chosen,
                "locked": v in self.locked_types,
            }
            for v, label in RequestedAnalysis.AnalysisType.choices
        ]

    @transaction.atomic
    def save(self) -> list[str]:
        """Saves the request; returns what changed (for the message)."""
        r, data, changed = self.request_obj, self.cleaned_data, []

        if data["study_accession"] != r.study_accession:
            r.study_accession = data["study_accession"]
            # Another study: the old ENA results and links no longer apply; the page checks again.
            r.ena_checked_at, r.ena_access, r.ena_study, r.study = None, "", None, None
            r.requested_analyses.update(ena_checks=None, ena_checked_at=None)
            changed.append("study")
        is_private = data["privacy"] == "private"
        if is_private != r.is_private:
            r.is_private = is_private
            changed.append("privacy")
        for name in (
            "requester_name",
            "requester_email",
            "webin_submitter",
            "requester_notes",
        ):
            if data[name] != getattr(r, name):
                setattr(r, name, data[name])
                changed.append(
                    name.replace("_", " ").replace("requester ", "requester's ")
                )

        waiting = None if data["waiting_for"] == NOBODY else data["waiting_for"]
        if waiting != r.blocked_on or (
            waiting and data["waiting_note"] != r.blocked_note
        ):
            if waiting is None:
                r.clear_blocked(save=False)
            elif waiting != r.blocked_on:
                r.mark_blocked(waiting, note=data["waiting_note"], save=False)
            else:
                r.blocked_note = data["waiting_note"]
            changed.append("waiting")
        r.save()

        existing = {a.analysis_type: a for a in r.requested_analyses.all()}
        wanted = set(data["analysis_types"])
        for t in wanted - set(existing):
            existing[t] = r.requested_analyses.create(analysis_type=t)
        for t in set(existing) - wanted:
            existing.pop(t).delete()  # never one with runs: see clean_analysis_types
        if wanted != set(self.initial["analysis_types"]):
            changed.append("analysis types")
        for t, analysis in existing.items():
            target = data["assemblies_study_accession"] if t in ASSEMBLY_TYPES else ""
            if analysis.assemblies_study_accession != target:
                analysis.assemblies_study_accession = target
                analysis.save(
                    update_fields=["assemblies_study_accession", "updated_at"]
                )
                if "assemblies study" not in changed:
                    changed.append("assemblies study")
        return changed
