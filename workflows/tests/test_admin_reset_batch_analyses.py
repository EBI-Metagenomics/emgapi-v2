from unittest.mock import MagicMock, patch

import pytest

from analyses.models import Analysis
from workflows.admin.assembly_analysis_batch_analysis import (
    AssemblyAnalysisBatchAnalysisAdmin,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)


@pytest.fixture
def batch_with_analyses(
    raw_reads_mgnify_study, raw_reads_mgnify_sample, mgnify_assemblies, tmp_path
):
    for i in range(2):
        Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[i],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[i],
            pipeline_version=Analysis.PipelineVersions.v6_1,
        )
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    return batches[0]


@pytest.mark.django_db
@pytest.mark.parametrize(
    "action, status_field, pipeline",
    [
        ("reset_asa_to_pending", "asa_status", AssemblyAnalysisPipeline.ASA),
        ("reset_virify_to_pending", "virify_status", AssemblyAnalysisPipeline.VIRIFY),
        ("reset_map_to_pending", "map_status", AssemblyAnalysisPipeline.MAP),
        ("reset_all_pipelines_to_pending", "asa_status", AssemblyAnalysisPipeline.ASA),
    ],
)
def test_reset_refreshes_counts_when_list_is_filtered_by_running(
    batch_with_analyses, action, status_field, pipeline
):
    """
    Admin actions get the changelist's filtered queryset. Filtered by "status: running",
    re-evaluating it after the update matches nothing, so counts used to stay stale.
    """
    batch_with_analyses.batch_analyses.update(
        **{status_field: AssemblyAnalysisPipelineStatus.RUNNING}
    )
    batch_with_analyses.update_pipeline_status_counts()
    assert batch_with_analyses.is_running(pipeline)

    model_admin = AssemblyAnalysisBatchAnalysisAdmin(
        AssemblyAnalysisBatchAnalysis, admin_site=MagicMock()
    )
    filtered_queryset = AssemblyAnalysisBatchAnalysis.objects.filter(
        **{status_field: AssemblyAnalysisPipelineStatus.RUNNING}
    )
    with patch.object(model_admin, "message_user"):
        getattr(model_admin, action)(MagicMock(), filtered_queryset)

    batch_with_analyses.refresh_from_db()
    assert not batch_with_analyses.is_running(pipeline)
    assert (
        batch_with_analyses.pipeline_status_counts.get_for_pipeline(pipeline).pending
        == 2
    )
