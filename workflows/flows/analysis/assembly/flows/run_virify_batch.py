import uuid
from datetime import timedelta
from pathlib import Path

from django.db import transaction
from prefect import get_run_logger
from prefect.cache_policies import NONE
from prefect.runtime import flow_run

from activate_django_first import EMG_CONFIG

from workflows.flows.analyse_study_tasks.cleanup_pipeline_directories import (
    remove_dir,
)
from workflows.flows.analysis.assembly.flows.import_pipeline_batch import (
    import_pipeline_batch,
)
from workflows.flows.analysis.assembly.utils.status_update_hooks import (
    update_batch_status_counts,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.build_cli_command import cli_command
from workflows.prefect_utils.flows_utils import django_db_flow as flow
from workflows.prefect_utils.flows_utils import django_db_task as task
from workflows.prefect_utils.slurm_flow import (
    SubprocessFailedException,
    run_cluster_job,
)
from workflows.prefect_utils.slurm_policies import ResubmitAlwaysPolicy


@flow(
    flow_run_name="Run VIRify Batch: {assembly_analyses_batch_id}",
    on_running=[update_batch_status_counts],
    on_completion=[update_batch_status_counts],
    on_failure=[update_batch_status_counts],
    on_crashed=[update_batch_status_counts],
    on_cancellation=[update_batch_status_counts],
    retries=2,
    retry_delay_seconds=60,
)
def run_virify_batch(assembly_analyses_batch_id: uuid.UUID):
    """
    Runs the VIRify pipeline for a batch of assemblies.

    It expects the analyses to have been completed by ASA at this point. It will select those
    analyses and uses the ASA end-of-run virify samplesheet to pick up the assemblies to execute.

    The flow is idempotent: analyses that are already COMPLETED or NO_RESULTS for VIRify will be skipped.
    Only analyses with asa_status=COMPLETED and virify_status not in (COMPLETED, NO_RESULTS) will be processed.

    It doesn't validate the results or import them, but the results will be stored in the batch workspace.

    :param assembly_analyses_batch_id: Unique identifier for the assembly batch to be
        processed by the VIRify pipeline.
    :type assembly_analyses_batch_id: uuid.UUID
    :raises SubprocessFailedException: If the VIRify pipeline execution job fails.
    :raises Exception: For any unexpected errors during pipeline execution.
    """
    return run_virify_batch_task(assembly_analyses_batch_id)


@task(
    task_run_name="Run VIRIFY Batch: {assembly_analyses_batch_id}",
    cache_policy=NONE,
    log_prints=True,
)
def run_virify_batch_task(assembly_analyses_batch_id: uuid.UUID):
    """Run VIRIFY within the parent flow and refresh batch counts.

    :param assembly_analyses_batch_id: The assembly analysis batch identifier.
    :return: None.
    """
    try:
        return _run_virify_batch(assembly_analyses_batch_id)
    finally:
        batch = AssemblyAnalysisBatch.objects.get(id=assembly_analyses_batch_id)
        batch.update_pipeline_status_counts()


def _run_virify_batch(assembly_analyses_batch_id: uuid.UUID):
    """Execute VIRIFY for the selected batch."""
    logger = get_run_logger()

    # Lock the batch row to prevent two concurrent flows from both passing
    # the is_running() check before either writes its flow_run_id.
    with transaction.atomic():
        assembly_analysis_batch = AssemblyAnalysisBatch.objects.select_for_update().get(
            id=assembly_analyses_batch_id
        )

        if assembly_analysis_batch.is_running(AssemblyAnalysisPipeline.VIRIFY):
            # TODO: add reverse URL to study-assembly-analysis-status-summary admin page
            logger.warning(
                f"VIRify for batch {assembly_analyses_batch_id} is already being processed. "
                f"Current flow will exit to avoid duplicate processing."
            )
            return

        # Stop before the batch changes: this flow is also a standalone deployment, and it runs
        # the configured revision, so a batch of another version (e.g. v6 after the v6.1 upgrade) cannot run.
        assembly_analysis_batch.check_pipeline_version_is_configured()

        assembly_analysis_batch.virify_flow_run_id = flow_run.id
        assembly_analysis_batch.save()

    # Record pipeline version
    assembly_analysis_batch.set_pipeline_version(
        AssemblyAnalysisPipeline.VIRIFY,
        EMG_CONFIG.virify_pipeline.pipeline_git_revision,
    )

    # Check if all analyses are already completed for VIRify
    # Only process analyses that completed ASA but haven't completed VIRify yet
    # (NO_RESULTS: VIRify finished and found no viral sequence, so do not run it again)
    analyses_to_process = assembly_analysis_batch.batch_analyses.filter(
        asa_status=AssemblyAnalysisPipelineStatus.COMPLETED
    ).exclude(
        virify_status__in=[
            AssemblyAnalysisPipelineStatus.COMPLETED,
            AssemblyAnalysisPipelineStatus.NO_RESULTS,
        ]
    )

    if not analyses_to_process.exists():
        logger.info(
            "All ASA-completed analyses already have VIRify COMPLETED status, skipping VIRify execution"
        )
        return

    logger.info(
        f"Processing {analyses_to_process.count()} analyses for VIRify (skipping already-completed)"
    )

    # Mark only the analyses being processed as RUNNING (not the already-completed ones)
    analyses_to_process.update(virify_status=AssemblyAnalysisPipelineStatus.RUNNING)

    # Get ASA output directory to find samplesheet
    assembly_analysis_pipeline_outdir = assembly_analysis_batch.get_pipeline_workspace(
        AssemblyAnalysisPipeline.ASA.value
    )

    # Path to the virify samplesheet
    virify_samplesheet_path = (
        assembly_analysis_pipeline_outdir
        / EMG_CONFIG.assembly_analysis_pipeline.downstream_samplesheets_folder
        / EMG_CONFIG.assembly_analysis_pipeline.virify_samplesheet
    )

    # Check if the virify samplesheet exists
    if not virify_samplesheet_path.exists():
        logger.warning(
            f"Virify samplesheet {virify_samplesheet_path} does not exist. Skipping virify pipeline."
        )
        assembly_analysis_batch.last_error = (
            f"VIRify samplesheet not found at {virify_samplesheet_path}"
        )
        assembly_analysis_batch.save()
        # Mark all batch relations as failed for VIRify
        assembly_analysis_batch.batch_analyses.update(
            virify_status=AssemblyAnalysisPipelineStatus.FAILED
        )
        raise FileNotFoundError(assembly_analysis_batch.last_error)

    logger.info(
        f"Using samplesheet {virify_samplesheet_path} for VIRify pipeline, saving in batch"
    )
    assembly_analysis_batch.virify_samplesheet_path = str(virify_samplesheet_path)
    assembly_analysis_batch.save()

    mgnify_study = assembly_analysis_batch.study

    # Create VIRify workspace
    virify_outdir = assembly_analysis_batch.get_pipeline_workspace(
        AssemblyAnalysisPipeline.VIRIFY.value
    )

    logger.info(f"Using output dir {virify_outdir} for VIRify pipeline")

    nextflow_workdir = (
        Path(EMG_CONFIG.slurm.default_nextflow_workdir)
        / mgnify_study.ena_study.accession
        / f"{EMG_CONFIG.virify_pipeline.pipeline_name}_{EMG_CONFIG.virify_pipeline.pipeline_version}"
        / f"{assembly_analysis_batch.id}"
    )
    nextflow_workdir.mkdir(parents=True, exist_ok=True)

    # Build the command to run the virify pipeline
    command = cli_command(
        [
            (
                "nextflow",
                "run",
                EMG_CONFIG.virify_pipeline.pipeline_repo,
            ),
            (
                "-c",
                EMG_CONFIG.virify_pipeline.pipeline_config_file,
            ),
            (
                "-r",
                EMG_CONFIG.virify_pipeline.pipeline_git_revision,
            ),
            (
                "-profile",
                EMG_CONFIG.virify_pipeline.pipeline_nf_profile,
            ),
            "-resume",
            ("-work-dir", nextflow_workdir),
            ("--samplesheet", virify_samplesheet_path),
            ("--output", virify_outdir),
            EMG_CONFIG.slurm.use_nextflow_tower and "-with-tower",
            ("-ansi-log", "false"),
        ]
    )

    try:
        env_variables = (
            "ALL,TOWER_WORKSPACE_ID"
            + f"{',TOWER_ACCESS_TOKEN' if EMG_CONFIG.slurm.use_nextflow_tower else ''} "
        )
        run_cluster_job(
            name=f"Virify pipeline for study {mgnify_study.ena_study.accession}",
            command=command,
            expected_time=timedelta(
                days=EMG_CONFIG.virify_pipeline.pipeline_time_limit_days
            ),
            memory=f"{EMG_CONFIG.virify_pipeline.nextflow_master_job_memory_gb}G",
            environment=env_variables,
            input_files_to_hash=[virify_samplesheet_path],
            working_dir=virify_outdir,
            resubmit_policy=ResubmitAlwaysPolicy,  # We let Nextflow handle resubmissions
        )
    except Exception as e:
        error_type = (
            "VIRIfy pipeline failed"
            if isinstance(e, SubprocessFailedException)
            else "Unexpected error in VIRIfy pipeline"
        )
        logger.error(f"{error_type} for study {mgnify_study.ena_study.accession}: {e}")

        # Mark batch as failed
        assembly_analysis_batch.last_error = str(e)
        assembly_analysis_batch.save()

        # Only mark RUNNING analyses as FAILED (don't overwrite already-COMPLETED ones)
        assembly_analysis_batch.batch_analyses.filter(
            virify_status=AssemblyAnalysisPipelineStatus.RUNNING
        ).update(virify_status=AssemblyAnalysisPipelineStatus.FAILED)
        raise
    else:
        remove_dir(nextflow_workdir)  # will also delete past "abandoned" nextflow files

        # The analyses stay RUNNING: the import sets COMPLETED after it imports the results
        logger.info("VIRify pipeline completed successfully")

    ##################
    # Import results #
    ##################
    import_pipeline_batch(assembly_analysis_batch.id, AssemblyAnalysisPipeline.VIRIFY)
