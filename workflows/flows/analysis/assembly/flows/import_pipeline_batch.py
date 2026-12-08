import uuid

from activate_django_first import EMG_CONFIG  # noqa

from workflows.flows.analysis.assembly.tasks.process_import_results import (
    process_import_results,
)
from workflows.flows.analysis.assembly.tasks.validate_and_import import (
    validate_and_import_analyses,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.flows_utils import django_db_flow as flow


@flow(
    flow_run_name="Import {pipeline} batch: {batch_id}",
    retries=2,
    retry_delay_seconds=60,
)
def import_pipeline_batch(
    batch_id: uuid.UUID, pipeline: AssemblyAnalysisPipeline
) -> None:
    """
    Validate and import the results of one pipeline for the analyses of a batch that
    finished this pipeline, then record the outcome of each analysis.

    The runners keep the status RUNNING after the pipeline run. Only the import sets
    COMPLETED, so an analysis is not publishable until its results are imported.
    If the flow stops before the import, a retry runs the pipeline (with -resume) and the import again.

    :param batch_id: The AssemblyAnalysisBatch to process
    :param pipeline: The pipeline (ASA, VIRify or MAP)
    """
    batch = AssemblyAnalysisBatch.objects.get(id=batch_id)

    finished_run_ids = batch.batch_analyses.filter(
        **{f"{pipeline.value}_status": AssemblyAnalysisPipelineStatus.RUNNING}
    ).values_list("analysis_id", flat=True)

    analyses = list(
        batch.analyses.filter(id__in=finished_run_ids).select_related("assembly")
    )
    results = validate_and_import_analyses(
        analyses, pipeline, batch.get_pipeline_workspace(pipeline)
    )
    process_import_results(batch_id, results, pipeline)
