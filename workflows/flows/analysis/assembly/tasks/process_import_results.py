import uuid
from typing import List

from django.db.models import QuerySet
from django.utils import timezone
from prefect import get_run_logger

from activate_django_first import EMG_CONFIG  # noqa

from analyses.models import Analysis
from workflows.flows.analysis.assembly.utils.import_result import (
    ImportOutcome,
    ImportResult,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.flows_utils import django_db_task as task


@task(
    retries=2,
    retry_delay_seconds=60,
)
def process_import_results(
    assembly_analyses_batch_id: uuid.UUID,
    import_results: List[ImportResult],
    pipeline_type: AssemblyAnalysisPipeline,
):
    """
    Process the import results of one pipeline and update the statuses in bulk.

    - IMPORTED: the batch analysis pipeline status is COMPLETED.
    - NO_RESULTS: the batch analysis pipeline status is NO_RESULTS. This is not a failure.
    - Failed (validation or import): the batch analysis pipeline status is FAILED, the Analysis
      is marked ANALYSIS_QC_FAILED with the reason, and the error goes into the batch error log.
    - Always: the pipeline status counts of the batch are updated.
    - If any analysis failed: raise RuntimeError after the updates, so the batch flow stops.

    A retry reads the batch again and saves the error log once, so it does not log the errors twice.

    :param assembly_analyses_batch_id: The AssemblyAnalysisBatch to process
    :param import_results: List of import results from the importer task
    :param pipeline_type: The pipeline type (ASA, VIRify, or MAP)
    """
    logger = get_run_logger()
    status_field = f"{pipeline_type.value}_status"

    batch = AssemblyAnalysisBatch.objects.get(id=assembly_analyses_batch_id)

    imported_ids = [
        r.analysis_id for r in import_results if r.outcome == ImportOutcome.IMPORTED
    ]
    if imported_ids:
        batch.batch_analyses.filter(analysis_id__in=imported_ids).update(
            **{status_field: AssemblyAnalysisPipelineStatus.COMPLETED}
        )

    no_results_ids = [
        r.analysis_id for r in import_results if r.outcome == ImportOutcome.NO_RESULTS
    ]
    if no_results_ids:
        batch.batch_analyses.filter(analysis_id__in=no_results_ids).update(
            **{status_field: AssemblyAnalysisPipelineStatus.NO_RESULTS}
        )

    failed_results = [r for r in import_results if r.failed]
    if failed_results:
        batch.batch_analyses.filter(
            analysis_id__in=[r.analysis_id for r in failed_results]
        ).update(**{status_field: AssemblyAnalysisPipelineStatus.FAILED})

        mark_analyses_with_failed_status(import_results, pipeline_type)

        for result in failed_results:
            batch.log_error(
                pipeline_type=pipeline_type,
                error_type=result.error_type,
                message=result.error,
                analysis_id=result.analysis_id,
                save=False,  # Batch will be saved once after all errors logged
            )
        # Persist the errors in the batch
        batch.save()

    logger.info(
        f"{pipeline_type.value.upper()}: {len(imported_ids)} imported, "
        f"{len(no_results_ids)} analyses without results, "
        f"{len(failed_results)} failed"
    )
    batch.update_pipeline_status_counts(pipeline_type)

    if failed_results:
        details = "; ".join(
            f"Analysis {result.analysis_id}: {result.error}"
            for result in failed_results
        )
        raise RuntimeError(f"{pipeline_type.value.upper()} results failed: {details}")


def exclude_failed_analyses(analyses: QuerySet) -> QuerySet:
    """
    Remove the analyses that a pipeline, its report or the import marked as failed.

    The import of out-of-production results only continues with the other analyses.

    TODO: (Martin) - not sure this is the best place, but this "internal" batch check doesn't
          fit correctly in the analysis model IMO.
    :param analyses: The analyses to filter
    :return: The analyses not marked ANALYSIS_QC_FAILED
    """
    return analyses.exclude_by_statuses([Analysis.AnalysisStates.ANALYSIS_QC_FAILED])


@task
def mark_analyses_with_failed_status(
    import_results: List[ImportResult],
    pipeline_type: AssemblyAnalysisPipeline,
) -> None:
    """
    Mark analyses as failed with appropriate error messages.

    Updates Analysis.status to ANALYSIS_QC_FAILED and adds detailed error reasons
    for all failed imports/validations. Uses bulk update for performance.

    This function can be called independently to update analyses without batch context.

    :param import_results: List of import results from the importer task
    :param pipeline_type: The pipeline type (ASA, VIRify, or MAP)
    """
    logger = get_run_logger()

    failed_results = [r for r in import_results if r.failed]
    if not failed_results:
        return

    # Bulk fetch all failed analyses to avoid N+1 queries
    failed_analyses = {
        a.id: a
        for a in Analysis.objects.filter(id__in=[r.analysis_id for r in failed_results])
    }

    analyses_to_update = []
    for result in failed_results:
        analysis = failed_analyses[result.analysis_id]

        # Ensure status is initialized as a dictionary
        if not analysis.status:
            analysis.status = Analysis.AnalysisStates.default_status()

        prefix = f"{result.error_type.capitalize()} error"
        analysis.mark_status(
            Analysis.AnalysisStates.ANALYSIS_QC_FAILED,
            reason=f"{pipeline_type.value.upper()} {prefix}: {result.error}",
            save=False,
        )
        analyses_to_update.append(analysis)

    # Bulk update all analyses at once
    now = timezone.now()
    for analysis in analyses_to_update:
        analysis.updated_at = now
    Analysis.objects.bulk_update(analyses_to_update, ["status", "updated_at"])
    logger.info(f"Marked {len(analyses_to_update)} analyses as ANALYSIS_QC_FAILED")
