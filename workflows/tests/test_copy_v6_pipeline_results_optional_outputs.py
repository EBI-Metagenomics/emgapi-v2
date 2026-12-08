from unittest.mock import patch

import pytest

from analyses.models import Analysis
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_single_analysis_results,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)


@pytest.mark.django_db
@pytest.mark.parametrize(
    "virify_status, map_status, copied",
    [
        # VIRify found no viral sequence, MAP ran
        (
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            [AssemblyAnalysisPipeline.ASA, AssemblyAnalysisPipeline.MAP],
        ),
        # VIRify and MAP did not run
        (
            AssemblyAnalysisPipelineStatus.PENDING,
            AssemblyAnalysisPipelineStatus.PENDING,
            [AssemblyAnalysisPipeline.ASA],
        ),
        (
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.COMPLETED,
            list(AssemblyAnalysisPipeline),
        ),
    ],
)
@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.copy_schema_directories"
)
def test_copy_single_analysis_results_copies_only_completed_pipelines(
    mock_copy_schema_directories,
    virify_status,
    map_status,
    copied,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
    prefect_harness,
):
    batch = AssemblyAnalysisBatch.objects.create(
        study=raw_reads_mgnify_study,
        workspace_dir=str(tmp_path),
        batch_type="assembly_analysis",
    )
    analysis = Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version="6.1",
    )
    batch_analysis_job = AssemblyAnalysisBatchAnalysis.objects.create(
        batch=batch,
        analysis=analysis,
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        virify_status=virify_status,
        map_status=map_status,
    )
    assembly_accession = analysis.assembly_or_run.first_accession

    mock_copy_schema_directories.return_value = []

    result = copy_single_analysis_results(
        analysis=analysis,
        batch_analysis_job=batch_analysis_job,
        batch=batch,
        destination_root=tmp_path / "ftp",
    )

    assert result.success is True
    assert result.errors == []
    assert [
        call.kwargs["source_base"]
        for call in mock_copy_schema_directories.call_args_list
    ] == [
        batch.get_pipeline_workspace(pipeline) / assembly_accession
        for pipeline in copied
    ]
