from pathlib import Path
from unittest.mock import patch

import pytest

from analyses.models import Analysis
from workflows.flows.analysis.assembly.flows.run_map_batch import (
    run_map_batch,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.slurm_flow import SubprocessFailedException


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.import_pipeline_batch")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.make_samplesheet_for_map")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.flow_run")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.run_cluster_job")
def test_run_map_batch_success(
    mock_run_cluster_job,
    mock_flow_run,
    mock_make_samplesheet,
    mock_import_pipeline_batch,
    prefect_harness,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """Test running the MAP pipeline successfully."""
    # Set up mocks
    mock_flow_run.id = "test_flow_run_id"

    # Mock samplesheet creation
    samplesheet_path = tmp_path / "samplesheets" / "map_samplesheet.csv"
    samplesheet_path.parent.mkdir(parents=True, exist_ok=True)
    samplesheet_path.write_text(
        "sample,assembly,proteins_gff,proteins_faa,virify_gff\n"
    )
    mock_make_samplesheet.return_value = (samplesheet_path, 1)

    # Create analyses with assemblies using fixtures
    # One with VIRify COMPLETED, one with VIRify NO_RESULTS
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[1],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[1],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    # Create batch using get_or_create_batches_for_study
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    # Set initial pipeline status on batch relations
    # First analysis: virify_status=COMPLETED
    # Second analysis: virify_status=NO_RESULTS (VIRify found no viral sequence)
    batch_analyses = list(batch.batch_analyses.all())
    ba1 = batch_analyses[0]
    ba1.asa_status = AssemblyAnalysisPipelineStatus.COMPLETED
    ba1.virify_status = AssemblyAnalysisPipelineStatus.COMPLETED
    ba1.map_status = AssemblyAnalysisPipelineStatus.PENDING
    ba1.save()

    ba2 = batch_analyses[1]
    ba2.asa_status = AssemblyAnalysisPipelineStatus.COMPLETED
    ba2.virify_status = AssemblyAnalysisPipelineStatus.NO_RESULTS
    ba2.map_status = AssemblyAnalysisPipelineStatus.PENDING
    ba2.save()

    # Call the flow function
    run_map_batch(assembly_analyses_batch_id=batch.id)

    # Asserts methods are called
    mock_run_cluster_job.assert_called_once()
    mock_import_pipeline_batch.assert_called_once()

    # Verify that the task was called with the correct IDs
    mock_make_samplesheet.assert_called_once()
    args, kwargs = mock_make_samplesheet.call_args
    assert args[0] == batch.id
    assert set(kwargs["analysis_batch_job_ids"]) == {ba1.id, ba2.id}
    assert kwargs["output_dir"] == Path(batch.workspace_dir) / "samplesheets"

    # The analyses stay RUNNING: the import (mocked here) sets COMPLETED
    mock_import_pipeline_batch.assert_called_once_with(
        batch.id, AssemblyAnalysisPipeline.MAP
    )
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.map.running == batch.total_analyses
    assert (
        batch.batch_analyses.filter(
            map_status=AssemblyAnalysisPipelineStatus.RUNNING
        ).count()
        == 2
    )


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("qc_failed", [False, True])
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.import_pipeline_batch")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.make_samplesheet_for_map")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.flow_run")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.run_cluster_job")
def test_run_map_batch_skips_failed_virify(
    mock_run_cluster_job,
    mock_flow_run,
    mock_make_samplesheet,
    mock_import_pipeline_batch,
    qc_failed,
    prefect_harness,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """
    MAP does not run after a VIRify failure: a cluster-job failure (no QC flag), or results
    that are not valid (ANALYSIS_QC_FAILED). The analysis is not published.
    """
    # Set up mocks
    mock_flow_run.id = "test_flow_run_id"

    # Create analysis with assembly
    analysis = Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    ba = batch.batch_analyses.get(analysis=analysis)
    ba.asa_status = AssemblyAnalysisPipelineStatus.COMPLETED
    ba.virify_status = AssemblyAnalysisPipelineStatus.FAILED
    ba.map_status = AssemblyAnalysisPipelineStatus.PENDING
    ba.save()
    if qc_failed:
        analysis.mark_status(Analysis.AnalysisStates.ANALYSIS_QC_FAILED)

    # Call the flow function
    run_map_batch(assembly_analyses_batch_id=batch.id)

    # Asserts
    mock_run_cluster_job.assert_not_called()
    mock_make_samplesheet.assert_not_called()

    # Verify status remains PENDING
    ba.refresh_from_db()
    assert ba.map_status == AssemblyAnalysisPipelineStatus.PENDING


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.flow_run")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.make_samplesheet_for_map")
def test_run_map_batch_process_failed(
    mock_make_samplesheet,
    mock_flow_run,
    mock_run_cluster_job,
    prefect_harness,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """Test running the MAP pipeline when the cluster job fails."""
    # Set up mocks
    mock_flow_run.id = "test_flow_run_id"

    # Mock samplesheet creation
    samplesheet_path = tmp_path / "samplesheets" / "map_samplesheet.csv"
    samplesheet_path.parent.mkdir(parents=True, exist_ok=True)
    samplesheet_path.write_text(
        "sample,assembly,proteins_gff,proteins_faa,virify_gff\n"
    )
    mock_make_samplesheet.return_value = (samplesheet_path, 1)

    mock_run_cluster_job.side_effect = SubprocessFailedException(123, 1)

    # Create analyses with assemblies using fixtures
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[1],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[1],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    # Set initial pipeline status on batch relations
    batch.batch_analyses.update(
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        map_status=AssemblyAnalysisPipelineStatus.PENDING,
    )

    with pytest.raises(SubprocessFailedException):
        run_map_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    # Verify that the task was called with the correct IDs
    mock_make_samplesheet.assert_called_once()
    args, kwargs = mock_make_samplesheet.call_args
    assert args[0] == batch.id
    assert len(kwargs["analysis_batch_job_ids"]) == batch.total_analyses

    # Verify that the batch state was updated to FAILED
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.map.failed == batch.total_analyses


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.make_samplesheet_for_map")
def test_run_map_batch_no_samplesheet(
    mock_make_samplesheet,
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """Test running the MAP pipeline when the samplesheet doesn't exist."""
    # Mock samplesheet creation to return a non-existent path
    nonexistent_path = tmp_path / "nonexistent" / "map_samplesheet.csv"
    mock_make_samplesheet.return_value = (nonexistent_path, 0)

    # Create analysis with assembly using fixtures
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    # Create batch using get_or_create_batches_for_study
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    # Set initial pipeline status on batch relations
    batch.batch_analyses.update(
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        map_status=AssemblyAnalysisPipelineStatus.PENDING,
    )

    # Call the flow-function-batch results dir won't have samplesheet
    with pytest.raises(FileNotFoundError):
        run_map_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    # Verify that the task was called with the correct IDs
    mock_make_samplesheet.assert_called_once()
    args, kwargs = mock_make_samplesheet.call_args
    assert args[0] == batch.id
    # All analyses should be processed because they are COMPLETED for VIRify
    assert len(kwargs["analysis_batch_job_ids"]) == batch.total_analyses

    # Verify that the batch state shows failure (no samplesheet means it can't run)
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.map.failed == batch.total_analyses


@pytest.mark.django_db(transaction=True)
def test_run_map_batch_rejects_batch_of_another_pipeline_version(
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """The standalone MAP deployment must not run MAP v5 on a v6 batch."""
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6,
    )
    batch = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6,
        workspace_dir=tmp_path,
        skip_completed=False,
    )[0]
    batch.batch_analyses.update(
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        virify_status=AssemblyAnalysisPipelineStatus.COMPLETED,
    )

    with pytest.raises(ValueError, match="cannot run with this configuration"):
        run_map_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    batch.refresh_from_db()
    assert batch.map_flow_run_id is None
    assert not batch.pipeline_versions
    assert (
        batch.batch_analyses.get().map_status == AssemblyAnalysisPipelineStatus.PENDING
    )
