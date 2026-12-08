from unittest.mock import patch

import pytest
from django.conf import settings

from analyses.models import Analysis
from workflows.flows.analysis.assembly.flows.import_pipeline_batch import (
    import_pipeline_batch,
)
from workflows.flows.analysis.assembly.flows.run_virify_batch import (
    run_virify_batch,
)
from workflows.flows.analysis.assembly.utils.import_result import (
    ImportOutcome,
    ImportResult,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.slurm_flow import SubprocessFailedException


@pytest.fixture
def mock_virify_outdir(tmp_path):
    """Create a mock virify output directory with GFF files."""
    # Create the final GFF folder
    gff_dir = tmp_path / settings.EMG_CONFIG.virify_pipeline.final_gff_folder
    gff_dir.mkdir(parents=True)

    # Create a mock GFF file
    gff_file = gff_dir / "test_virify.gff"
    gff_file.write_text("Mock GFF content")

    return tmp_path


@pytest.fixture
def mock_assembly_pipeline_outdir(tmp_path):
    """Create a mock assembly pipeline output directory with a virify samplesheet."""
    # Create the downstream samplesheets folder
    samplesheets_dir = (
        tmp_path
        / settings.EMG_CONFIG.assembly_analysis_pipeline.downstream_samplesheets_folder
    )
    samplesheets_dir.mkdir(parents=True)

    # Create a mock virify samplesheet
    samplesheet_path = (
        samplesheets_dir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.virify_samplesheet
    )
    samplesheet_path.write_text("sample,assembly\ntest_sample,test_assembly.fasta")

    return tmp_path


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.import_pipeline_batch")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.flow_run")
def test_run_virify_batch_success(
    mock_flow_run,
    mock_run_cluster_job,
    mock_import_pipeline_batch,
    prefect_harness,
    mock_assembly_pipeline_outdir,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """Test running the virify pipeline successfully."""
    # Set up mocks
    mock_flow_run.id = "test_flow_run_id"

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
    batch.batch_analyses.update(
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED,
        virify_status=AssemblyAnalysisPipelineStatus.PENDING,
        map_status=AssemblyAnalysisPipelineStatus.PENDING,
    )

    # Create the VIRify samplesheet in the expected location
    asa_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA.value)
    samplesheets_dir = (
        asa_outdir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.downstream_samplesheets_folder
    )
    samplesheets_dir.mkdir(parents=True, exist_ok=True)
    samplesheet_path = (
        samplesheets_dir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.virify_samplesheet
    )
    samplesheet_path.write_text("sample,assembly\ntest_sample,test_assembly.fasta")

    # GoGoFlow
    run_virify_batch(assembly_analyses_batch_id=batch.id)

    mock_run_cluster_job.assert_called_once()
    command = mock_run_cluster_job.call_args.kwargs["command"]
    assert f"--samplesheet {samplesheet_path}" in command
    # VIRify v4 removed --use_proteins: the samplesheet gives the proteins
    assert "--use_proteins" not in command
    mock_import_pipeline_batch.assert_called_once_with(
        batch.id, AssemblyAnalysisPipeline.VIRIFY
    )

    # The analyses stay RUNNING: the import (mocked here) sets COMPLETED
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.virify.running == batch.total_analyses


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.flow_run")
def test_run_virify_batch_process_failed(
    mock_flow_run,
    mock_run_cluster_job,
    prefect_harness,
    mock_assembly_pipeline_outdir,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """Test running the virify pipeline when the cluster job fails."""
    # Set up mocks
    mock_flow_run.id = "test_flow_run_id"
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
        virify_status=AssemblyAnalysisPipelineStatus.PENDING,
        map_status=AssemblyAnalysisPipelineStatus.PENDING,
    )

    # Create the VIRify samplesheet in the expected location
    asa_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA.value)
    samplesheets_dir = (
        asa_outdir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.downstream_samplesheets_folder
    )
    samplesheets_dir.mkdir(parents=True, exist_ok=True)
    samplesheet_path = (
        samplesheets_dir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.virify_samplesheet
    )
    samplesheet_path.write_text("sample,assembly\ntest_sample,test_assembly.fasta")

    # Process failures must propagate to the flow.
    with pytest.raises(SubprocessFailedException):
        run_virify_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    # Verify batch status is FAILED
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.virify.failed == batch.total_analyses


@pytest.mark.django_db(transaction=True)
def test_run_virify_batch_no_samplesheet(
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """Test running the virify pipeline when the samplesheet doesn't exist."""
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
        virify_status=AssemblyAnalysisPipelineStatus.PENDING,
        map_status=AssemblyAnalysisPipelineStatus.PENDING,
    )

    # GoGoFlow
    with pytest.raises(FileNotFoundError):
        run_virify_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    # Verify that the batch state shows failure (no samplesheet means it can't run)
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.virify.failed == batch.total_analyses


@pytest.mark.django_db(transaction=True)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.process_import_results"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
)
def test_import_pipeline_batch_virify_success(
    mock_validate_and_import,
    mock_process_results,
    prefect_harness,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """Test importing VIRify results successfully: one pass, then one record of the outcomes."""
    analysis_one = Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )
    analysis_two = Analysis.objects.create(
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

    # VIRify finished (RUNNING until the import), so the import picks them up
    batch.batch_analyses.update(
        virify_status=AssemblyAnalysisPipelineStatus.RUNNING,
    )

    import_results = [
        ImportResult(
            analysis_id=analysis.id,
            outcome=ImportOutcome.IMPORTED,
            downloads_count=5,
        )
        for analysis in (analysis_one, analysis_two)
    ]
    mock_validate_and_import.return_value = import_results

    # GoGoFlow
    import_pipeline_batch(batch.id, AssemblyAnalysisPipeline.VIRIFY)

    mock_validate_and_import.assert_called_once()
    analyses, pipeline, base_path = mock_validate_and_import.call_args.args
    assert {a.id for a in analyses} == {analysis_one.id, analysis_two.id}
    assert pipeline == AssemblyAnalysisPipeline.VIRIFY
    assert base_path == batch.get_pipeline_workspace(AssemblyAnalysisPipeline.VIRIFY)

    mock_process_results.assert_called_once_with(
        batch.id, import_results, AssemblyAnalysisPipeline.VIRIFY
    )


@pytest.mark.django_db(transaction=True)
def test_run_virify_batch_rejects_batch_of_another_pipeline_version(
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """The standalone VIRify deployment must not run VIRify v4 on a v6 batch."""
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
    batch.batch_analyses.update(asa_status=AssemblyAnalysisPipelineStatus.COMPLETED)

    with pytest.raises(ValueError, match="cannot run with this configuration"):
        run_virify_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    batch.refresh_from_db()
    assert batch.virify_flow_run_id is None
    assert not batch.pipeline_versions
    assert (
        batch.batch_analyses.get().virify_status
        == AssemblyAnalysisPipelineStatus.PENDING
    )


@pytest.mark.django_db(transaction=True)
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.import_pipeline_batch")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.flow_run")
def test_run_virify_batch_skips_no_results(
    mock_flow_run,
    mock_run_cluster_job,
    mock_import_pipeline_batch,
    prefect_harness,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    tmp_path,
):
    """A re-run does not run VIRify again for analyses where it found no viral sequence."""
    mock_flow_run.id = "test_flow_run_id"
    for i in range(2):
        Analysis.objects.create(
            study=raw_reads_mgnify_study,
            sample=raw_reads_mgnify_sample[i],
            ena_study=raw_reads_mgnify_study.ena_study,
            assembly=mgnify_assemblies[i],
            pipeline_version=Analysis.PipelineVersions.v6_1,
        )
    batch = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )[0]
    ba_completed, ba_no_results = batch.batch_analyses.all()
    batch.batch_analyses.update(asa_status=AssemblyAnalysisPipelineStatus.COMPLETED)
    batch.batch_analyses.filter(id=ba_completed.id).update(
        virify_status=AssemblyAnalysisPipelineStatus.COMPLETED
    )
    batch.batch_analyses.filter(id=ba_no_results.id).update(
        virify_status=AssemblyAnalysisPipelineStatus.NO_RESULTS
    )

    run_virify_batch(assembly_analyses_batch_id=batch.id)

    mock_run_cluster_job.assert_not_called()
    mock_import_pipeline_batch.assert_not_called()
    ba_no_results.refresh_from_db()
    assert ba_no_results.virify_status == AssemblyAnalysisPipelineStatus.NO_RESULTS
