"""Tests for study analysis features."""

import pytest
from django.contrib.admin.sites import AdminSite
from django.core.management import call_command
from django.test import RequestFactory

from analyses.admin.study import (
    StudyAdmin,
    StudyExperimentTypeFilter,
    StudyPipelineVersionFilter,
)
from analyses.models import Analysis, Study


@pytest.mark.django_db
def test_refresh_features(raw_read_analyses):
    study = raw_read_analyses[0].study
    study.features.has_prev6_analyses = True
    study.features.curation_note = "Keep this value"
    study.save()
    for analysis, experiment_type, version in zip(
        raw_read_analyses,
        ["AMPLI", "ASSEM", "AMPLI"],
        ["V6.1", "V5", "V6.1"],
    ):
        Analysis.objects.filter(pk=analysis.pk).update(
            status={"analysis_annotations_imported": True},
            experiment_type=experiment_type,
            pipeline_version=version,
        )

    study.refresh_features()
    study.refresh_from_db()
    assert study.features.experiment_types == ["AMPLI", "ASSEM"]
    assert study.features.pipeline_versions == ["V5", "V6.1"]
    assert study.features.has_v6_analyses is True
    assert study.features.has_prev6_analyses is True
    assert study.features.curation_note == "Keep this value"
    assert Study.objects.filter(
        features__contains={"pipeline_versions": ["V6.1"]}
    ).exists()
    assert not Study.objects.filter(
        features__contains={"pipeline_versions": ["V6"]}
    ).exists()

    Analysis.objects.filter(pk=raw_read_analyses[1].pk).update(is_suppressed=True)
    Analysis.objects.filter(pk=raw_read_analyses[2].pk).update(status={})
    study.refresh_features()
    assert study.features.experiment_types == ["AMPLI"]
    assert study.features.pipeline_versions == ["V6.1"]

    study.analyses.update(status={})
    study.refresh_features()
    study.refresh_from_db()
    assert study.features.experiment_types == []
    assert study.features.pipeline_versions == []
    assert study.features.has_v6_analyses is False


@pytest.mark.django_db
def test_refresh_features_command(raw_reads_mgnify_study):
    study = raw_reads_mgnify_study
    study.features.pipeline_versions = ["V6"]
    study.save()
    call_command("refresh_study_features")
    study.refresh_from_db()
    assert study.features.pipeline_versions == []


@pytest.mark.django_db
@pytest.mark.parametrize(
    "filter_class, parameter, value",
    [
        (StudyExperimentTypeFilter, "experiment_type", "AMPLI"),
        (StudyPipelineVersionFilter, "pipeline_version", "V6.1"),
    ],
)
def test_study_admin_feature_filters(
    raw_reads_mgnify_study, filter_class, parameter, value
):
    study = raw_reads_mgnify_study
    study.features.experiment_types = ["AMPLI"]
    study.features.pipeline_versions = ["V6.1"]
    study.save()
    request = RequestFactory().get("/")
    study_filter = filter_class(
        request, {parameter: [value]}, Study, StudyAdmin(Study, AdminSite())
    )
    queryset = study_filter.queryset(request, Study.objects.all())
    assert list(queryset) == [study]
