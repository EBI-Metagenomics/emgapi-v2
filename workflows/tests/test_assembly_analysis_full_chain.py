import gzip
from pathlib import Path
from unittest.mock import call, patch

import pytest
from django.conf import settings

from analyses.models import (
    Analysis,
)
from workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch import (
    run_assembly_batch,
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


def setup_asa_output_helpers(asa_outdir: Path, assembly_accession: str):
    """
    Create mock ASA pipeline output files.

    :param asa_outdir: ASA output directory
    :param assembly_accession: Assembly accession
    """
    # Create assembly-specific directory
    assembly_dir = asa_outdir / assembly_accession
    assembly_dir.mkdir(parents=True, exist_ok=True)

    # Create CDS directory
    cds_dir = assembly_dir / settings.EMG_CONFIG.assembly_analysis_pipeline.cds_folder
    cds_dir.mkdir(parents=True, exist_ok=True)

    # Create CDS GFF file (required for MAP)
    cds_gff = cds_dir / f"{assembly_accession}_predicted_cds.gff.gz"
    with gzip.open(cds_gff, "wt") as f:
        f.write("##gff-version 3\n# Mock CDS GFF content")

    # Create CDS protein FASTA file (required for MAP)
    cds_faa = cds_dir / f"{assembly_accession}_predicted_cds.faa.gz"
    with gzip.open(cds_faa, "wt") as f:
        f.write(">awesome_contig_1\nMKKL")

    # Create QC filtered contigs (required for MAP)
    qc_dir = assembly_dir / settings.EMG_CONFIG.assembly_analysis_pipeline.qc_folder
    qc_dir.mkdir(parents=True, exist_ok=True)

    qc_fasta = qc_dir / f"{assembly_accession}_filtered_contigs.fasta.gz"
    with gzip.open(qc_fasta, "wt") as f:
        f.write(">awesome_contig\nACGTACGTACGT")

    # Create downstream samplesheets directory
    samplesheets_dir = (
        asa_outdir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.downstream_samplesheets_folder
    )
    samplesheets_dir.mkdir(parents=True, exist_ok=True)

    # Create VIRify samplesheet
    virify_samplesheet = (
        samplesheets_dir
        / settings.EMG_CONFIG.assembly_analysis_pipeline.virify_samplesheet
    )
    virify_samplesheet.write_text(
        "\n".join(
            [
                "id,assembly,fastq_1,fastq_2,proteins",
                f"{assembly_accession},,,{assembly_accession}.fasta",
            ]
        )
    )

    # Create analysed_assemblies.csv (required for set_post_assembly_analysis_states)
    analysed_assemblies_csv = asa_outdir / "analysed_assemblies.csv"
    analysed_assemblies_csv.write_text(f"{assembly_accession},completed")


def import_all(analyses, pipeline, base_path) -> list[ImportResult]:
    """Mock of validate_and_import_analyses: the results of all the analyses are imported."""
    return [
        ImportResult(analysis_id=analysis.id, outcome=ImportOutcome.IMPORTED)
        for analysis in analyses
    ]


def setup_virify_output_helpers(virify_outdir: Path, assembly_accession: str):
    """
    Create mock VIRify pipeline output files.

    :param virify_outdir: VIRify output directory
    :param assembly_accession: Assembly accession
    """
    # Create assembly-specific directory with VIRify GFF
    assembly_dir = virify_outdir / assembly_accession
    gff_dir = assembly_dir / settings.EMG_CONFIG.virify_pipeline.final_gff_folder
    gff_dir.mkdir(parents=True, exist_ok=True)

    # Create VIRify GFF file (gzipped with index files to match schema expectation)
    virify_gff = gff_dir / f"{assembly_accession}_virify.gff.gz"
    with gzip.open(virify_gff, "wt") as f:
        f.write("##gff-version 3\n# Mock VIRify GFF content\n")

    # Create index files
    virify_gff.with_suffix(".gz.gzi").touch()
    virify_gff.with_suffix(".gz.csi").touch()


def setup_map_output_helpers(map_outdir: Path, assembly_accession: str):
    """
    Create mock MAP pipeline output files.

    :param map_outdir: MAP output directory
    :param assembly_accession: Assembly accession
    """
    # Create assembly-specific directory with gff subdirectory
    assembly_dir = map_outdir / assembly_accession
    gff_dir = assembly_dir / settings.EMG_CONFIG.map_pipeline.final_gff_folder
    gff_dir.mkdir(parents=True, exist_ok=True)

    # Create MAP GFF file in the gff subdirectory to match schema expectation
    map_gff = gff_dir / f"{assembly_accession}_mobilome.gff.gz"
    with gzip.open(map_gff, "wt") as f:
        f.write("##gff-version 3\n# Mock MAP GFF content")
    map_gff.with_suffix(".gz.gzi").touch(exist_ok=True)
    map_gff.with_suffix(".gz.csi").touch(exist_ok=True)

    # MAP always writes the QC reports in the results directory of the assembly
    (assembly_dir / f"{assembly_accession}_discarded_mge.txt").touch()
    (assembly_dir / f"{assembly_accession}_overlap_report.txt").write_text(
        "contig\tcoord_1\tcoord_2\n"
    )


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("ingest_proteins", [False, True])
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.make_samplesheet_assembly"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_cluster_job"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.flow_run"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_asa_batch.set_post_assembly_analysis_states"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.generate_assembly_analysis_pipeline_batch_summary"
)
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.run_cluster_job")
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.copy_assembly_batch_results"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_deployment"
)
def test_full_chain_success(
    mock_start_ingestion,
    mock_run_deployment,
    mock_map_cluster_job,
    mock_virify_cluster_job,
    mock_generate_summary,
    mock_import_analyses,
    mock_set_post_states,
    mock_asa_flow_run,
    mock_asa_cluster_job,
    mock_make_samplesheet,
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
    ingest_proteins,
    monkeypatch,
):
    """
    Test successful execution of full ASA → VIRify → MAP chain.

    Verifies:
    - All three pipelines execute in sequence
    - State transitions are correct
    - Metrics are recorded for each pipeline
    - Downloads are generated (mocked)
    - The protein ingestion starts only if it is enabled
    """
    monkeypatch.setattr(
        "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.protein_ingestion_enabled",
        lambda: ingest_proteins,
    )
    # Set up mocks
    mock_asa_flow_run.id = "test_asa_flow_run_id"
    mock_asa_cluster_job.return_value = None  # ASA succeeds
    mock_virify_cluster_job.return_value = None  # VIRify succeeds
    mock_map_cluster_job.return_value = None  # MAP succeeds

    # Mock set_post_assembly_analysis_states to mark analyses as completed
    def mock_set_states_side_effect(assembly_current_outdir, assembly_analyses_ids):
        """All the analyses pass the ASA reports: they stay RUNNING until the import."""
        for analysis_id in assembly_analyses_ids:
            analysis = Analysis.objects.get(id=analysis_id)
            analysis.status = Analysis.AnalysisStates.ANALYSIS_STARTED
            analysis.save()

    mock_set_post_states.side_effect = mock_set_states_side_effect
    mock_import_analyses.side_effect = import_all

    mock_make_samplesheet.return_value = (
        tmp_path / "samplesheet.csv",
        "test_hash",
    )  # Mock samplesheet returns (path, hash)

    # Create analyses with assemblies
    assembly_accession = mgnify_assemblies[0].first_accession
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    # Create batch
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    # Set up mock output files for all three pipelines
    asa_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA)
    virify_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.VIRIFY)
    map_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.MAP)

    setup_asa_output_helpers(asa_outdir, assembly_accession)
    setup_virify_output_helpers(virify_outdir, assembly_accession)
    setup_map_output_helpers(map_outdir, assembly_accession)

    # Run the full chain
    state = run_assembly_batch(assembly_analyses_batch_id=batch.id, return_state=True)
    assert state.is_completed()

    # Verify ASA execution
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.asa.completed == batch.total_analyses
    assert batch.asa_flow_run_id == "test_asa_flow_run_id"
    assert mock_asa_cluster_job.called
    assert mock_set_post_states.called
    assert mock_import_analyses.called

    # Verify VIRify execution
    assert batch.pipeline_status_counts.virify.completed == batch.total_analyses
    assert mock_virify_cluster_job.called

    # Verify MAP execution
    assert batch.pipeline_status_counts.map.completed == batch.total_analyses
    assert mock_map_cluster_job.called

    # Verify summary generation was called
    assert mock_generate_summary.called

    assert mock_start_ingestion.call_args_list == (
        [
            call(
                name="ingest-assembly-proteins/ingest_assembly_proteins_deployment",
                timeout=0,
            )
        ]
        if ingest_proteins
        else []
    )

    from workflows.prefect_utils.testing_utils import get_logs_for_flow_run

    logs = get_logs_for_flow_run(state.state_details.flow_run_id)
    assert "VIRify pipeline completed successfully" in logs
    assert "MAP pipeline completed successfully" in logs
    batch.refresh_from_db()
    assert batch.virify_flow_run_id == str(state.state_details.flow_run_id)
    assert batch.map_flow_run_id == str(state.state_details.flow_run_id)


@pytest.mark.django_db(transaction=True)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.make_samplesheet_assembly"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_cluster_job"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.flow_run"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_asa_batch.set_post_assembly_analysis_states"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.generate_assembly_analysis_pipeline_batch_summary"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.copy_assembly_batch_results"
)
def test_asa_failure_stops_chain(
    mock_copy_assembly_batch_results,
    mock_generate_summary,
    mock_set_post_states,
    mock_import_analyses,
    mock_asa_flow_run,
    mock_asa_cluster_job,
    mock_generate_samplesheet,
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """
    Test that ASA failure stops the chain.

    When ASA fails, VIRify and MAP should not run.
    """
    # Set up mocks
    mock_asa_flow_run.id = "test_asa_flow_run_id"
    mock_asa_cluster_job.side_effect = SubprocessFailedException(123, 1)
    mock_generate_samplesheet.return_value = (tmp_path / "samplesheet.csv", "test_hash")

    # Create analysis
    Analysis.objects.create(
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

    # Run the flow - should raise an exception
    with pytest.raises(SubprocessFailedException):
        run_assembly_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    # Verify ASA failed (status counts already updated by the hook)
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.asa.failed == batch.total_analyses
    assert batch.last_error is not None

    # Verify VIRify and MAP were not started
    assert batch.pipeline_status_counts.virify.pending == batch.total_analyses
    assert batch.pipeline_status_counts.map.pending == batch.total_analyses


@pytest.mark.django_db(transaction=True)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.make_samplesheet_assembly"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_cluster_job"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.flow_run"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_asa_batch.set_post_assembly_analysis_states"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.generate_assembly_analysis_pipeline_batch_summary"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
)
@patch("workflows.flows.analysis.assembly.flows.run_map_batch.run_cluster_job")
@patch("workflows.flows.analysis.assembly.flows.run_virify_batch.run_cluster_job")
@patch(
    "workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results.copy_single_analysis_results"
)
def test_virify_failure_partial_results(
    mock_copy_single_analysis_results,
    mock_virify_cluster_job,
    mock_map_cluster_job,
    mock_validate_and_import,
    mock_generate_summary,
    mocked_set_post_states,
    mock_asa_flow_run,
    mock_asa_cluster_job,
    mock_generate_samplesheet,
    prefect_harness,
    monkeypatch,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """
    When VIRify fails, MAP should not run and ASA state should be.
    """
    # Set up mocks
    mock_asa_flow_run.id = "test_asa_flow_run_id"
    mock_asa_cluster_job.return_value = None
    mock_validate_and_import.side_effect = import_all
    mock_map_cluster_job.return_value = None

    # Mock ASA schema validation
    # TODO: this is repeated
    def mock_set_states_side_effect(_, assembly_analyses_ids):
        """All the analyses pass the ASA reports: they stay RUNNING until the import."""
        for analysis_id in assembly_analyses_ids:
            analysis = Analysis.objects.get(id=analysis_id)
            analysis.status[Analysis.AnalysisStates.ANALYSIS_STARTED.value] = True
            analysis.save()

    mocked_set_post_states.side_effect = mock_set_states_side_effect

    mock_virify_cluster_job.side_effect = SubprocessFailedException(123, 1)

    mock_generate_samplesheet.return_value = (tmp_path / "samplesheet.csv", "test_hash")

    # Create analysis
    assembly_accession = mgnify_assemblies[0].first_accession
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    # Create batch
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    # Set up ASA output (so it completes) but VIRify will fail
    asa_outdir = batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA)
    setup_asa_output_helpers(asa_outdir, assembly_accession)

    from workflows.flows.analysis.assembly.flows.run_virify_batch import (
        run_virify_batch_task,
    )

    monkeypatch.setattr(
        "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_virify_batch",
        run_virify_batch_task.with_options(retries=0),
    )

    # Run the flow
    with pytest.raises(SubprocessFailedException):
        run_assembly_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    assert mocked_set_post_states.called

    # Verify ASA completed
    batch.refresh_from_db()
    assert batch.pipeline_status_counts.asa.completed == batch.total_analyses

    # Verify VIRify failed
    assert batch.pipeline_status_counts.virify.failed == batch.total_analyses
    assert (
        batch.batch_analyses.filter(
            virify_status=AssemblyAnalysisPipelineStatus.FAILED
        ).count()
        == 1
    )

    # Verify MAP was not started
    assert batch.pipeline_status_counts.map.pending == batch.total_analyses

    # A pipeline failure stops summary generation.
    mock_generate_summary.assert_not_called()

    # Nothing of the analysis is published, not even ASA (the flow stops before the batch copy)
    mock_copy_single_analysis_results.assert_not_called()
    analysis = batch.analyses.get()
    assert not analysis.external_results_dir
    assert not analysis.status.get(
        Analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED
    )


@pytest.mark.django_db(transaction=True)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.make_samplesheet_assembly"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_cluster_job"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.flow_run"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_pipeline_batch.validate_and_import_analyses"
)
@patch(
    "workflows.flows.analysis.assembly.flows.import_asa_batch.set_post_assembly_analysis_states"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.generate_assembly_analysis_pipeline_batch_summary"
)
@patch(
    "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.copy_assembly_batch_results"
)
def test_asa_not_ready_for_virify(
    mock_copy_assembly_batch_results,
    mock_generate_summary,
    mock_set_post_states,
    mock_import_analyses,
    mock_asa_flow_run,
    mock_asa_cluster_job,
    mock_generate_samplesheet,
    monkeypatch,
    prefect_harness,
    tmp_path,
    raw_reads_mgnify_study,
    raw_reads_mgnify_sample,
    mgnify_assemblies,
):
    """
    Test ASA completing but not ready for VIRify (missing samplesheet).

    Should mark ASA as PARTIAL_RESULTS and skip VIRify/MAP.
    """
    # Set up mocks
    mock_asa_flow_run.id = "test_asa_flow_run_id"
    mock_asa_cluster_job.return_value = None  # ASA succeeds
    mock_generate_samplesheet.return_value = (tmp_path / "samplesheet.csv", "test_hash")
    mock_import_analyses.side_effect = import_all

    # Mock ASA schema validation
    def mock_set_states_side_effect(_, assembly_analyses_ids):
        """All the analyses pass the ASA reports: they stay RUNNING until the import."""
        for analysis_id in assembly_analyses_ids:
            analysis = Analysis.objects.get(id=analysis_id)
            analysis.status = Analysis.AnalysisStates.ANALYSIS_STARTED
            analysis.save()

    mock_set_post_states.side_effect = mock_set_states_side_effect

    # Create analysis
    Analysis.objects.create(
        study=raw_reads_mgnify_study,
        sample=raw_reads_mgnify_sample[0],
        ena_study=raw_reads_mgnify_study.ena_study,
        assembly=mgnify_assemblies[0],
        pipeline_version=Analysis.PipelineVersions.v6_1,
    )

    # Create batch
    batches = AssemblyAnalysisBatch.objects.get_or_create_batches_for_study(
        study=raw_reads_mgnify_study,
        pipeline=Analysis.PipelineVersions.v6_1,
        workspace_dir=tmp_path,
        skip_completed=False,
    )
    batch = batches[0]

    from workflows.flows.analysis.assembly.flows.run_virify_batch import (
        run_virify_batch_task,
    )

    monkeypatch.setattr(
        "workflows.flows.analysis.assembly.flows.run_assembly_analysis_pipeline_batch.run_virify_batch",
        run_virify_batch_task.with_options(retries=0),
    )
    with pytest.raises(FileNotFoundError):
        run_assembly_batch.with_options(retries=0)(assembly_analyses_batch_id=batch.id)

    assert mock_import_analyses.called

    batch.refresh_from_db()
    assert batch.pipeline_status_counts.asa.completed == batch.total_analyses

    # Verify VIRify and MAP were not run
    assert batch.pipeline_status_counts.virify.failed == batch.total_analyses
    assert batch.pipeline_status_counts.map.pending == batch.total_analyses
