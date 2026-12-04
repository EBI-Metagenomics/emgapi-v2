from pathlib import Path
from unittest.mock import patch

import pytest

from analyses.models import Analysis
from workflows.flows.analysis.assembly.tasks.assembly_analysis_pipeline_batch_study_summary_generator import (
    generate_assembly_analysis_pipeline_batch_summary,
    generate_assembly_analysis_pipeline_summary,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisBatchAnalysis,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)

GENERATOR = "workflows.flows.analysis.assembly.tasks.assembly_analysis_pipeline_batch_study_summary_generator"


@pytest.fixture
def mock_summary_generator():
    """Mock the toolkit run; keep the content of the assemblies CSV it gets."""
    csv_contents = []

    def read_csv(output_dir, asa_workspace, assemblies_csv, output_prefix):
        # The CSV is in a temporary directory: read it during the call
        csv_contents.append(Path(assemblies_csv).read_text())
        return [output_dir / f"{output_prefix}_summary.tsv"]

    with patch(
        f"{GENERATOR}._run_assembly_summary_generator", side_effect=read_csv
    ) as mock_run:
        mock_run.csv_contents = csv_contents
        yield mock_run


@pytest.mark.django_db
def test_summary_csv_lists_the_given_assemblies(
    mock_summary_generator, raw_reads_mgnify_study, tmp_path, prefect_harness
):
    asa_workspace = tmp_path / "asa"
    asa_workspace.mkdir()

    generate_assembly_analysis_pipeline_summary(
        study_accession=raw_reads_mgnify_study.accession,
        asa_workspace=asa_workspace,
        assembly_accessions=["ERZ000001", "ERZ000002"],
        output_dir=tmp_path / "summaries",
    )

    mock_summary_generator.assert_called_once()
    # No header, one row for each assembly, in the format of the toolkit
    assert mock_summary_generator.csv_contents == [
        "ERZ000001,success\nERZ000002,success\n"
    ]
    # Not written next to the pipeline output
    assert not list(asa_workspace.iterdir())


@pytest.mark.django_db
def test_no_summary_without_assemblies(
    mock_summary_generator, raw_reads_mgnify_study, tmp_path, prefect_harness
):
    result = generate_assembly_analysis_pipeline_summary(
        study_accession=raw_reads_mgnify_study.accession,
        asa_workspace=tmp_path,
        assembly_accessions=[],
    )

    assert result is None
    mock_summary_generator.assert_not_called()


@pytest.mark.django_db
def test_batch_summary_lists_only_published_analyses(
    mock_summary_generator,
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
    virify_statuses = [
        AssemblyAnalysisPipelineStatus.COMPLETED,
        AssemblyAnalysisPipelineStatus.FAILED,
    ]
    for assembly, virify_status in zip(mgnify_assemblies, virify_statuses):
        analysis = Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[0],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=assembly,
        )
        AssemblyAnalysisBatchAnalysis.objects.create(
            batch=batch,
            analysis=analysis,
            asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
            virify_status=virify_status,
            map_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        )

    generate_assembly_analysis_pipeline_batch_summary(batch.id)

    assert mock_summary_generator.csv_contents == [
        f"{mgnify_assemblies[0].first_accession},success\n"
    ]
    assert mock_summary_generator.call_args.kwargs[
        "asa_workspace"
    ] == batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA)
