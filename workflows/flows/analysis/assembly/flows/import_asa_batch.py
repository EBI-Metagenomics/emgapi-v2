import uuid

from activate_django_first import EMG_CONFIG  # noqa

from workflows.flows.analysis.assembly.flows.import_pipeline_batch import (
    import_pipeline_batch,
)
from workflows.flows.analysis.assembly.tasks.set_post_assembly_analysis_states import (
    set_post_assembly_analysis_states,
)
from workflows.models import (
    AssemblyAnalysisBatch,
    AssemblyAnalysisPipeline,
    AssemblyAnalysisPipelineStatus,
)
from workflows.prefect_utils.flows_utils import django_db_flow as flow


@flow(
    flow_run_name="Import ASA Batch: {assembly_analyses_batch_id}",
    retries=2,
    retry_delay_seconds=60,
)
def import_asa_batch(assembly_analyses_batch_id: uuid.UUID):
    """
    Imports Assembly Analysis Pipeline results for a given batch.

    This flow will validate the results, update statuses based on analysis outcomes,
    and import data if validation succeeds.

    :param assembly_analyses_batch_id: The AssemblyAnalysisBatch to process
    """
    batch = AssemblyAnalysisBatch.objects.get(id=assembly_analyses_batch_id)
    # A retry runs ASA only for the analyses without ASA COMPLETED, and the pipeline
    # replaces the reports. The new reports do not list the analyses that completed in
    # an earlier run, so apply the reports only to the analyses of the last run (RUNNING).
    last_run_analysis_ids = batch.batch_analyses.filter(
        asa_status=AssemblyAnalysisPipelineStatus.RUNNING
    ).values_list("analysis_id", flat=True)
    # Set post-assembly analysis status based on pipeline output CSVs
    # Docs https://github.com/EBI-Metagenomics/assembly-analysis-pipeline/blob/dev/docs/output.md#per-study-output-files
    set_post_assembly_analysis_states(
        batch.get_pipeline_workspace(AssemblyAnalysisPipeline.ASA),
        list(last_run_analysis_ids),
    )
    import_pipeline_batch(assembly_analyses_batch_id, AssemblyAnalysisPipeline.ASA)
