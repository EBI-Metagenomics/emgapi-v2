from prefect import get_run_logger
from prefect.flow_engine import load_flow_run

from activate_django_first import EMG_CONFIG  # noqa

import analyses.models
import workflows.models
from analyses.pipeline_versions import V6_FAMILY_PATTERN
from emgapiv2.config import normalise_mgnify_pipeline_version
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_v6_study_summaries,
)
from workflows.flows.analyse_study_tasks.shared.study_summary import (
    get_assembly_study_summaries_version_to_publish,
    merge_assembly_study_summaries,
)
from workflows.flows.analysis import AnalysisType
from workflows.flows.analysis.assembly.tasks.add_assembly_study_summaries_to_downloads import (
    add_assembly_study_summaries_to_downloads,
)
from workflows.prefect_utils.flows_utils import django_db_flow as flow


def merge_and_publish_study_summaries(
    mgnify_study: analyses.models.Study, pipeline_versions: list[str]
):
    """
    Merge the study summaries of each pipeline version, then publish the newest version.

    Each version is merged in its own directory (asa_v6, asa_v6.1, ...).
    The summaries of all versions have the same file names in study-summaries/,
    so only the newest version with summaries (also from earlier finalizations) is published.

    :param mgnify_study: The study
    :param pipeline_versions: Normalised versions of the batch analyses, oldest first, e.g. ["v6", "v6.1"]
    """
    logger = get_run_logger()

    logger.info(f"Merging the study summaries of pipeline versions {pipeline_versions}")
    for pipeline_version in pipeline_versions:
        merge_assembly_study_summaries(
            mgnify_study.accession,
            cleanup_partials=True,
            pipeline_version=pipeline_version,
        )

    mgnify_study.refresh_from_db()
    published_pipeline_version = get_assembly_study_summaries_version_to_publish(
        mgnify_study, pipeline_versions
    )
    if published_pipeline_version is None:
        logger.warning(
            f"No study summaries for pipeline versions {pipeline_versions}. Skipping publication."
        )
        return

    logger.info(
        f"Publishing the study summaries of pipeline version {published_pipeline_version}"
    )
    add_assembly_study_summaries_to_downloads(
        mgnify_study.accession, pipeline_version=published_pipeline_version
    )
    copy_v6_study_summaries(
        mgnify_study.accession,
        analysis_type=AnalysisType.ASSEMBLY,
        pipeline_version=published_pipeline_version,
    )


@flow(
    name="Generate the study summary and mark the study as completed.",
    flow_run_name="Finalize assembly: {study_accession}",
)
def finalize_assembly_study(study_accession: str):
    """
    Run the last study level steps on study assembly analysis batches.
    This method checks that all the study batches have finished running, as in each
    batch 3 flows (aca, virify and map) are not running anymore. This is not ideal, and I'm
    working to improve it.
    TODO: Improve as is_running() is not enough, flows may have failed or haven't even started!

    This includes:
    - Merging assembly study summaries
    - Adding summaries to downloads
    - Copying v6 study summaries
    - Updating study features

    :param study_accession: Study accession (MGYS e.g. MGYS00001234, or ENA e.g. ERP000001)
    :type study_accession: str
    """
    logger = get_run_logger()

    try:
        mgnify_study = analyses.models.Study.objects.get(accession=study_accession)
    except analyses.models.Study.DoesNotExist:
        mgnify_study = analyses.models.Study.objects.get_by_accession(study_accession)

    # Check if all batches are complete.
    # All the batches of the study are checked, for all pipeline versions: the study summaries
    # are made from the partials of all batches, so a running batch of any version must finish first.
    batches = workflows.models.AssemblyAnalysisBatch.objects.filter(
        study=mgnify_study,
    )

    logger.info(f"Found {batches.count()} batches for study {study_accession}")

    # Check for incomplete batches
    incomplete_count = 0
    for batch in batches:
        # Each batch has 3 potential flows: asa, virify and map.
        # This is a blunt approach of fetching those flows and making sure they are not running
        flow_ids = [
            batch.asa_flow_run_id,
            batch.virify_flow_run_id,
            batch.map_flow_run_id,
        ]
        for flow_id in flow_ids:
            try:
                if load_flow_run(flow_id).is_running():
                    incomplete_count += 1
                    break
            except Exception:
                logger.error(f"Flow ID {flow_id} is not an integer. Skipping...")
                continue

    if incomplete_count > 0:
        logger.warning(
            f"{incomplete_count} flows are still running. Skipping finalization."
        )
        return

    logger.info(
        "All batches flows have finished running. Running finalization steps..."
    )

    # Each batch writes its partials to the directory of its pipeline version (asa_v6, asa_v6.1, ...),
    # e.g. a study can have v6 batches from before the v6.1 upgrade.
    pipeline_versions = [
        normalise_mgnify_pipeline_version(version.value)
        for version in batches.analysis_pipeline_versions()
    ]
    if pipeline_versions:
        merge_and_publish_study_summaries(mgnify_study, pipeline_versions)
    else:
        logger.warning(
            f"No analyses in the batches of {study_accession}. Skipping the study summaries."
        )

    mgnify_study.refresh_from_db()

    mgnify_study.features.has_v6_analyses = mgnify_study.analyses.filter(
        pipeline_version__iregex=V6_FAMILY_PATTERN, is_ready=True
    ).exists()

    mgnify_study.save()

    logger.info(f"Finalization complete for study {study_accession}")
