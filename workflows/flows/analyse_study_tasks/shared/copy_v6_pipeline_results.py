import uuid
from pathlib import Path

from prefect import get_run_logger
from prefect.deployments import run_deployment
from pydantic import BaseModel, Field

from activate_django_first import EMG_CONFIG

from analyses.models import Analysis, Study
from emgapiv2.config import normalise_mgnify_pipeline_version
from workflows.data_io_utils.file_rules.common_rules import DirectoryExistsRule
from workflows.data_io_utils.filenames import (
    accession_prefix_separated_dir_path,
    trailing_slash_ensured_dir,
)
from workflows.data_io_utils.schemas.base import (
    PipelineDirectorySchema,
    PipelineResultSchema,
)
from workflows.data_io_utils.schemas.pipelines import result_schema_for
from workflows.flows.analyse_study_tasks.shared.study_summary import (
    DWCREADY_CSV,
    PIPELINE_CONFIGS,
    STUDY_SUMMARY_TSV,
)
from workflows.flows.analysis import AnalysisType
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.build_cli_command import cli_command
from workflows.prefect_utils.flows_utils import django_db_task as task

# The extensions of the result files to publish, for all the pipelines.
# An extension that a pipeline does not make matches no file of it.
PUBLISHED_EXTENSIONS = [
    "yml",
    "yaml",
    "txt",
    "html",
    "json",
    "tsv",
    "csv",
    "fa",
    "fasta",
    "gz",
    # Amplicon and raw-reads pipelines
    "mseq",
    "deoverlapped",
    # Index files of the indexed downloads (assembly pipelines)
    "fai",
    "csi",
    "gzi",
]


class CopyError(BaseModel):
    """Error from copying one pipeline result directory."""

    pipeline_name: str
    source: Path
    message: str


class BatchCopyResult(BaseModel):
    """Result for copying one analysis from an assembly batch."""

    analysis_id: int
    # None when nothing was copied (the analysis is not published)
    destination_folder: Path | None = None
    success: bool
    errors: list[CopyError] = Field(default_factory=list)


@task(
    name="Copy Pipeline Results",
    task_run_name="Copy Pipeline Results for {analysis_accession}",
)
def copy_v6_pipeline_results(analysis_accession: str, timeout: int = 14400):
    """
    Copies pipeline result files for a given analysis to a designated directory based
    on the privacy level of the analysis and study. The function ensures the correct
    destination is identified, filters files by specified extensions, and synchronizes
    data securely.

    :param analysis_accession: The accession of the analysis to copy results for.
    :param timeout: Timeout in seconds for the move operation (default: 4 hours)
    """
    # TODO: should we reconsider this as run in bulk for several analyses? (or a batch).
    logger = get_run_logger()

    analysis = Analysis.objects.get(accession=analysis_accession)
    study = analysis.study

    source = trailing_slash_ensured_dir(analysis.results_dir)

    experiment_type_label = Analysis.ExperimentTypes(
        analysis.experiment_type
    ).label.lower()

    assert (
        analysis.is_private == study.is_private == analysis.assembly_or_run.is_private
    )  # Shouldn't ever be untrue, just a helper for the future

    destination_root = (
        EMG_CONFIG.slurm.private_results_dir
        if analysis.is_private
        else EMG_CONFIG.slurm.ftp_results_dir
    )

    destination = str(
        Path(destination_root)
        / accession_prefix_separated_dir_path(study.first_accession, -3)
        / accession_prefix_separated_dir_path(
            analysis.assembly_or_run.first_accession, -3
        )
        / analysis.pipeline_version
        / experiment_type_label
    )
    logger.info(
        f"Will copy results for {analysis_accession} from {analysis.results_dir} to {destination}"
    )

    command = cli_command(
        [
            "rsync",
            "-av",
            "--prune-empty-dirs",
            "--include=*/",
        ]
        + [f"--include=*.{ext}" for ext in PUBLISHED_EXTENSIONS]
        + ["--exclude=*"]
    )

    flowrun = run_deployment(
        name="move-data/move_data_deployment",
        parameters={
            "move_command": command,
            "source": source,
            "target": destination,
        },
        job_variables={
            "partition": EMG_CONFIG.slurm.datamover_partition,
        },
        timeout=timeout,
    )
    logger.info(f"Mover flowrun is {flowrun}")

    analysis.external_results_dir = Path(destination).relative_to(destination_root)

    logger.info(
        f"Analysis {analysis} now has results at {analysis.external_results_dir} in {EMG_CONFIG.slurm.ftp_results_dir}"
    )

    analysis.save()


@task(name="Copy Study Summaries")
def copy_v6_study_summaries(
    study_accession: str,
    analysis_type: AnalysisType = AnalysisType.AMPLICON,
    timeout: int = 14400,
    pipeline_version: str | None = None,
):
    """
    Copy study summaries from a pipeline's results subdirectory to external results dir.

    The source directory is computed from ``study.results_dir`` and the pipeline config
    for the given ``analysis_type``, e.g. ``{results_dir}/amplicon_v6.1/``.
    This matches the directory layout produced by :func:`merge_study_summaries`.

    The destination is a folder for the pipeline version, e.g. ``{study}/study-summaries/v6/``
    or ``{study}/study-summaries/v6.1/``, because each version makes files with the same names,
    and all the versions are published.

    :param study_accession: The accession of the study to copy summaries for.
    :param analysis_type: Pipeline type whose summaries should be copied.
    :param timeout: Timeout in seconds for the move operation (default: 4 hours).
    :param pipeline_version: MGnify pipeline version of the summaries, e.g. "v6".
        Default: the configured version of the pipeline.
    """
    logger = get_run_logger()

    study = Study.objects.get(accession=study_accession)

    if not study.results_dir:
        logger.warning(f"Study {study} has no results dir, skipping")
        return

    pipeline_config = PIPELINE_CONFIGS[analysis_type]
    pipeline_version = normalise_mgnify_pipeline_version(
        pipeline_version or pipeline_config.pipeline_version
    )
    pipeline_subdir = f"{pipeline_config.pipeline_name}_{pipeline_version}"
    source_dir = study.results_dir_path / pipeline_subdir

    command = cli_command(
        [
            "rsync",
            "-av",
            f"--include=PRJ*{STUDY_SUMMARY_TSV}",
            f"--include=[DES]RP*{STUDY_SUMMARY_TSV}",
            f"--include=PRJ*{DWCREADY_CSV}",
            f"--include=[DES]RP*{DWCREADY_CSV}",
            "--exclude=*",
        ]
    )
    source = trailing_slash_ensured_dir(str(source_dir))

    destination_root = (
        EMG_CONFIG.slurm.private_results_dir
        if study.is_private
        else EMG_CONFIG.slurm.ftp_results_dir
    )
    destination = f"{destination_root}/{accession_prefix_separated_dir_path(study.first_accession, -3)}/study-summaries/"
    target = trailing_slash_ensured_dir(Path(destination) / pipeline_version)

    flowrun = run_deployment(
        name="move-data/move_data_deployment",
        parameters={
            "move_command": command,
            "source": source,
            "target": target,
            "make_target": True,
        },
        job_variables={
            "partition": EMG_CONFIG.slurm.datamover_partition,
        },
        timeout=timeout,
    )
    logger.info(f"Mover flowrun is {flowrun}")

    study.external_results_dir = Path(destination).parent.relative_to(destination_root)
    study.save()

    logger.info(
        f"Study {study} now has results at {study.external_results_dir} in {destination_root}"
    )


@task(
    description="Copy an Assembly Batch's Results",
    task_run_name="Copy Assembly Batch Results for batch {batch_id} to {destination_root}",
)
def copy_assembly_batch_results_to_destination_folder(
    batch_id: uuid.UUID,
    destination_root: str | Path,
    timeout: int = 14400,
) -> list[BatchCopyResult]:
    """
    Copy results from all three assembly analysis pipelines (ASA, VIRify, MAP) for all
    analyses in a batch to a destination results directory.

    For each analysis in the batch, creates the following structure:
    - {destination_root}/{study_path}/{assembly_accession}/ - ASA results at root
    - {destination_root}/{study_path}/{assembly_accession}/virify/ - VIRify results
    - {destination_root}/{study_path}/{assembly_accession}/mobilome-annotation/ - MAP results

    Only the publishable analyses are copied (see ``AssemblyAnalysisBatch.publishable_batch_analyses``).
    The other analyses get a failed copy result, and nothing of them is copied.

    :param batch_id: The UUID of the AssemblyAnalysisBatch to copy results for
    :param destination_root: The root directory to copy results into
    :param timeout: Timeout in seconds for each move operation (default: 4 hours)
    :return: One copy result per analysis in the batch
    """
    logger = get_run_logger()

    batch = AssemblyAnalysisBatch.objects.get(id=batch_id)
    destination_root = Path(destination_root)
    publishable_ids = set(
        batch.publishable_batch_analyses().values_list("id", flat=True)
    )

    copy_results: list[BatchCopyResult] = []
    for batch_analysis_job in batch.batch_analyses.select_related(
        "analysis__study", "analysis__assembly"
    ):
        if batch_analysis_job.id not in publishable_ids:
            copy_results.append(_not_published_result(batch_analysis_job, batch))
            continue
        copy_results.append(
            copy_single_analysis_results(
                analysis=batch_analysis_job.analysis,
                batch_analysis_job=batch_analysis_job,
                batch=batch,
                destination_root=destination_root,
                timeout=timeout,
            )
        )

    logger.info(f"Completed copying results for batch {batch_id} to {destination_root}")

    return copy_results


def _not_published_result(
    batch_analysis_job, batch: AssemblyAnalysisBatch
) -> BatchCopyResult:
    """
    The copy result of an analysis that is not published: ASA did not complete, or a pipeline failed.

    :param batch_analysis_job: The batch relation with the per-pipeline statuses
    :param batch: The batch of the analysis
    :return: A failed copy result, with no destination folder
    """
    logger = get_run_logger()
    analysis = batch_analysis_job.analysis
    message = (
        f"Analysis {analysis.accession} is not published: "
        f"ASA {batch_analysis_job.asa_status}, "
        f"VIRify {batch_analysis_job.virify_status}, "
        f"MAP {batch_analysis_job.map_status}"
    )
    logger.error(message)
    return BatchCopyResult(
        analysis_id=analysis.id,
        success=False,
        errors=[
            CopyError(
                pipeline_name=AssemblyAnalysisPipeline.ASA.value,
                source=batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA)
                / analysis.assembly.first_accession,
                message=message,
            )
        ],
    )


@task
def copy_single_analysis_results(
    analysis: Analysis,
    batch_analysis_job,
    batch: AssemblyAnalysisBatch,
    destination_root: Path,
    timeout: int = 14400,
) -> BatchCopyResult:
    """
    Copy results for a single assembly analysis from the batch workspace to external results.

    Call it only for a publishable analysis (``AssemblyAnalysisBatch.publishable_batch_analyses``).
    It copies ASA, and VIRify and MAP when their status is COMPLETED (NO_RESULTS is
    skipped). It does not validate: the import validated the results.

    :param analysis: The analysis to copy results for
    :param batch_analysis_job: The batch relation containing per-pipeline statuses
    :param batch: The batch containing the analysis
    :param destination_root: The root directory for copied results
    :param timeout: Timeout in seconds for each move operation (default: 4 hours)
    :return: Copy result for this analysis
    """
    logger = get_run_logger()

    # The results folder looks like ERPxxxx/ERZyyy/ERZyyyyy

    assembly_accession = analysis.assembly_or_run.first_accession
    study_accession = analysis.study.first_accession

    destination_base = (
        destination_root
        / accession_prefix_separated_dir_path(study_accession, -3)
        / accession_prefix_separated_dir_path(assembly_accession, -3)
        / analysis.pipeline_version
        / Analysis.ExperimentTypes.ASSEMBLY.label.lower()
    )

    logger.info(
        f"Copying results for {analysis.accession} (assembly: {assembly_accession})"
    )

    copy_errors: list[CopyError] = []

    # The import validated the results and set the statuses: COMPLETED means valid results.
    # VIRify and MAP can have no results (NO_RESULTS): nothing to copy.
    pipelines_to_copy = [AssemblyAnalysisPipeline.ASA] + [
        pipeline
        for pipeline in (AssemblyAnalysisPipeline.VIRIFY, AssemblyAnalysisPipeline.MAP)
        if getattr(batch_analysis_job, f"{pipeline.value}_status")
        == AssemblyAnalysisPipelineStatus.COMPLETED
    ]
    for pipeline in pipelines_to_copy:
        errors = copy_schema_directories(
            schema=result_schema_for(pipeline),
            source_base=batch.get_pipeline_workspace(pipeline) / assembly_accession,
            destination_base=destination_base,
            timeout=timeout,
        )
        if errors:
            logger.error(f"{pipeline.label} copy for {analysis.accession} failed")
        copy_errors.extend(errors)

    if copy_errors:
        error_summary = "; ".join(error.message for error in copy_errors)
        logger.error(
            f"Failed to copy results for {analysis.accession}: {error_summary}"
        )
        return BatchCopyResult(
            analysis_id=analysis.id,
            destination_folder=destination_base,
            success=False,
            errors=copy_errors,
        )

    logger.info(f"Analysis {analysis.accession} results copied to {destination_base}")
    return BatchCopyResult(
        analysis_id=analysis.id,
        destination_folder=destination_base,
        success=True,
    )


@task
def copy_schema_directories(
    schema: PipelineResultSchema,
    source_base: Path,
    destination_base: Path,
    timeout: int = 14400,
) -> list[CopyError]:
    """Copy all top-level directories defined by a pipeline result schema.

    It does not validate: the import validated the results. The copy runs only for results
    that passed (batch: pipeline status COMPLETED; out-of-production: the analysis is not
    ANALYSIS_QC_FAILED). Only a missing required directory fails the copy (see
    :func:`copy_schema_directory`).

    :param schema: The result schema of the pipeline.
    :param source_base: The results directory of the run, e.g. ``<workspace>/<assembly>``.
    :param destination_base: Root directory for copied results.
    :param timeout: Timeout in seconds for each move-data deployment.
    :return: The copy errors. Empty when all the directories were copied.
    """

    logger = get_run_logger()
    errors: list[CopyError] = []
    logger.info(
        f"Copying {len(schema.directories)} top-level directories for {schema.pipeline_name} "
        f"from {source_base} to {destination_base}"
    )

    for directory_schema in schema.directories:
        errors.extend(
            copy_schema_directory(
                directory_schema=directory_schema,
                source_base=source_base,
                destination_base=destination_base,
                timeout=timeout,
            )
        )

    if not errors:
        logger.info(f"Copied {schema.pipeline_name} schema directories")
    else:
        logger.error(
            f"Failed to copy {len(errors)} {schema.pipeline_name} schema directories"
        )

    return errors


@task
def copy_schema_directory(
    directory_schema: PipelineDirectorySchema,
    source_base: Path,
    destination_base: Path,
    timeout: int = 14400,
) -> list[CopyError]:
    """
    Copy result directories according to the schema's external folder mapping.

    ``external_folder_name`` is the copy boundary. When it is set, this function
    copies that schema directory as one tree and stops there; child schemas are
    intentionally ignored because the import validated the expected nested files
    and directories. When it is not set, the schema node is treated
    as an internal grouping/container and only its children can become copy
    destinations.

    :param directory_schema: Schema node to inspect for a copy destination.
    :param source_base: Directory that contains ``directory_schema.folder_name``.
    :param destination_base: Root directory for copied results.
    :param timeout: Timeout in seconds for each move-data deployment.
    :return: The copy errors of this schema branch. Empty when all of it was copied.
    """

    logger = get_run_logger()
    source = source_base / directory_schema.folder_name
    if not source.exists():
        if DirectoryExistsRule in directory_schema.validation_rules:
            # The copy does not validate: it trusts the import, which validated the results
            # and set the pipeline status. But the sync deployment can also run alone (for
            # example after an import that crashed), so check this cheap part again.
            # TODO: add an IMPORTED pipeline status, copy only those results, and remove this check.
            message = f"Required directory {source} is missing"
            logger.error(message)
            return [
                CopyError(
                    pipeline_name=directory_schema.folder_name,
                    source=source,
                    message=message,
                )
            ]
        # An absent optional directory (e.g. rnas/ when no RNA is found): nothing to copy
        logger.info(
            f"Schema directory {directory_schema.folder_name} is not in {source_base}; "
            f"nothing to copy"
        )
        return []

    if not directory_schema.external_folder_name:
        # Unmapped schema nodes are structure only. Walk down until a mapped
        # child is found, but do not copy the container itself.
        logger.info(
            f"Schema directory {directory_schema.folder_name} has no external folder mapping; "
            f"checking {len(directory_schema.subdirectories)} child directories"
        )
        errors: list[CopyError] = []
        for subdirectory_schema in directory_schema.subdirectories:
            errors.extend(
                copy_schema_directory(
                    directory_schema=subdirectory_schema,
                    source_base=source,
                    destination_base=destination_base,
                    timeout=timeout,
                )
            )

        if not errors:
            logger.info(
                f"Finished child copy checks for unmapped schema directory {directory_schema.folder_name}"
            )
        else:
            logger.error(
                f"Failed child copy checks for unmapped schema directory {directory_schema.folder_name}: "
                f"{len(errors)} errors"
            )
        return errors

    # A mapped schema node owns the destination path, so copy it as a single
    # directory tree and stop instead of spawning rsyncs for nested schemas.
    destination = destination_base / directory_schema.external_folder_name
    logger.info(
        f"Schema directory {directory_schema.folder_name} maps to {directory_schema.external_folder_name}; "
        f"copying {source} to {destination}"
    )
    return copy_pipeline_results(
        pipeline_name=directory_schema.folder_name,
        source=source,
        destination=destination,
        timeout=timeout,
        include_patterns=directory_schema.copy_include_patterns,
    )


@task
def copy_pipeline_results(
    pipeline_name: str,
    source: Path,
    destination: Path,
    timeout: int = 14400,
    include_patterns: list[str] | None = None,
) -> list[CopyError]:
    """Copy one pipeline result directory if present.

    :param pipeline_name: Name for the log messages and the errors.
    :param source: The directory to copy.
    :param destination: The directory to copy to.
    :param timeout: Timeout in seconds for the move-data deployment.
    :param include_patterns: rsync include patterns of the files to copy, relative to ``source``.
        When set, they replace the extension filter: a pattern such as ``/gff/**``
        copies all the files that match it, of any type.
        Default: all the files with an extension in ``PUBLISHED_EXTENSIONS``.
    :return: The copy errors. Empty when the copy succeeded.
    """
    logger = get_run_logger()

    command = cli_command(
        [
            "rsync",
            "-av",
            "--prune-empty-dirs",
            "--include=*/",
        ]
        + (
            [f"--include={pattern}" for pattern in include_patterns]
            if include_patterns
            else [f"--include=*.{ext}" for ext in PUBLISHED_EXTENSIONS]
        )
        + ["--exclude=*"]
    )

    logger.info(f"Copying {pipeline_name} results: {source} -> {destination}")
    try:
        flowrun = run_deployment(
            name="move-data/move_data_deployment",
            parameters={
                "move_command": command,
                "source": trailing_slash_ensured_dir(str(source)),
                "target": str(destination),
                "make_target": True,
            },
            job_variables={
                "partition": EMG_CONFIG.slurm.datamover_partition,
            },
            timeout=timeout,
        )
    except Exception as exc:
        message = f"{pipeline_name} copy failed: {exc}"
        logger.error(message)
        return [
            CopyError(
                pipeline_name=pipeline_name,
                source=source,
                message=message,
            )
        ]

    logger.info(f"{pipeline_name} mover flowrun is {flowrun}")

    return []
