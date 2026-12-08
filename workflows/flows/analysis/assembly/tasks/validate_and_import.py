import logging
from collections import Counter
from pathlib import Path

from django.db import transaction
from prefect import get_run_logger

import activate_django_first  # noqa

from analyses.models import Analysis
from workflows.data_io_utils.mgnify_v6_utils.assembly import AssemblyResultImporter
from workflows.data_io_utils.schemas import (
    PipelineResultSchema,
    PipelineValidationError,
)
from workflows.data_io_utils.schemas.pipelines import result_schema_for
from workflows.flows.analysis.assembly.utils.import_result import (
    ImportOutcome,
    ImportResult,
)
from workflows.models import AssemblyAnalysisPipeline
from workflows.prefect_utils.flows_utils import django_db_task as task


def clear_pipeline_downloads(
    analysis: Analysis, pipeline_type: AssemblyAnalysisPipeline
):
    """
    Clear existing downloads for a specific pipeline from the analysis.

    This ensures idempotent imports by removing any previous download records
    before re-importing. This prevents FileExistsError on duplicate aliases
    when retrying failed imports.

    :param analysis: The Analysis object
    :param pipeline_type: The pipeline type (ASA, VIRify, or MAP)
    """

    logger = logging.getLogger(__name__)

    # Map pipeline types to their download_group prefixes
    pipeline_download_groups = {
        AssemblyAnalysisPipeline.ASA: Analysis.ASA_DOWNLOAD_GROUPS,
        AssemblyAnalysisPipeline.VIRIFY: [Analysis.VIRIFY],
        AssemblyAnalysisPipeline.MAP: [Analysis.MAP],
    }

    if pipeline_type not in pipeline_download_groups:
        logger.warning(
            f"Unknown pipeline type {pipeline_type}, skipping download cleanup"
        )
        return

    prefixes = pipeline_download_groups[pipeline_type]

    # Filter out downloads matching any of the pipeline's prefixes
    original_count = len(analysis.downloads)
    analysis.downloads = [
        dl
        for dl in analysis.downloads
        if not any(
            dl.get("download_group", "").startswith(prefix) for prefix in prefixes
        )
    ]

    removed_count = original_count - len(analysis.downloads)
    if removed_count > 0:
        logger.info(
            f"Cleared {removed_count} existing {pipeline_type.value.upper()} downloads from {analysis.accession} for idempotent retry"
        )
        analysis.save()


def validate_and_import(
    analysis: Analysis,
    schema: PipelineResultSchema,
    pipeline: AssemblyAnalysisPipeline,
    base_path: Path,
) -> ImportResult:
    """
    Validate the results of one pipeline for one analysis, then import them if they are valid.

    :param analysis: The analysis, with its assembly.
    :param schema: The result schema of the pipeline.
    :param pipeline: The pipeline.
    :param base_path: The pipeline workspace, with one folder for each assembly.
    :return: The outcome for this analysis.
    """
    logger = get_run_logger()
    identifier = analysis.assembly.first_accession

    # First, so that results that are not valid, or absent, do not keep an earlier import
    clear_pipeline_downloads(analysis, pipeline)

    if not schema.has_results(base_path, identifier):
        logger.info(f"No {schema.pipeline_name} results for {analysis}")
        return ImportResult(analysis_id=analysis.id, outcome=ImportOutcome.NO_RESULTS)

    try:
        schema.validate_results(base_path, identifier)
    except PipelineValidationError as e:
        logger.exception(f"Validation failed for {analysis}: {e}")
        return ImportResult(
            analysis_id=analysis.id,
            outcome=ImportOutcome.VALIDATION_FAILED,
            error=str(e),
        )
    except Exception as e:
        logger.exception(f"Unexpected error validating {analysis}: {e}")
        return ImportResult(
            analysis_id=analysis.id,
            outcome=ImportOutcome.VALIDATION_FAILED,
            error=f"Unexpected error: {e}",
        )

    try:
        # One transaction: a failed import leaves no partial annotations or downloads
        with transaction.atomic():
            downloads_count = AssemblyResultImporter(analysis).import_results(
                schema, base_path
            )
    except Exception as e:
        logger.exception(f"Unexpected error importing {analysis}: {e}")
        # The rollback restored the DB; make the object in memory match it
        analysis.refresh_from_db()
        return ImportResult(
            analysis_id=analysis.id,
            outcome=ImportOutcome.IMPORT_FAILED,
            error=f"Unexpected error: {e}",
        )

    logger.info(f"Imported {downloads_count} downloads for {analysis}")
    return ImportResult(
        analysis_id=analysis.id,
        outcome=ImportOutcome.IMPORTED,
        downloads_count=downloads_count,
    )


@task()
def validate_and_import_analyses(
    analyses: list[Analysis], pipeline: AssemblyAnalysisPipeline, base_path: Path
) -> list[ImportResult]:
    """
    Validate and import the results of one pipeline for each analysis.

    Each analysis goes through ``validate_and_import``: clear the earlier downloads of the
    pipeline, check for results, validate, then import in one transaction.

    :param analyses: The analyses, with their assemblies.
    :param pipeline: The pipeline (ASA, VIRify or MAP).
    :param base_path: The pipeline workspace, with one folder for each assembly.
    :return: The outcome for each analysis.
    """
    logger = get_run_logger()
    schema = result_schema_for(pipeline)
    results = [
        validate_and_import(analysis, schema, pipeline, base_path)
        for analysis in analyses
    ]
    outcomes = Counter(result.outcome.value for result in results)
    logger.info(
        f"{pipeline.value.upper()} results of {len(results)} analyses: {dict(outcomes)}"
    )
    return results
