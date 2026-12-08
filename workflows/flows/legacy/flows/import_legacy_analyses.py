import re
from pathlib import Path

from django.utils.text import slugify
from prefect import get_run_logger
from prefect.artifacts import create_table_artifact
from prefect.cache_policies import INPUTS, NONE, RUN_ID
from prefect.task_runners import ThreadPoolTaskRunner
from sqlalchemy import select

import activate_django_first  # noqa

from analyses.base_models.with_downloads_models import (
    DownloadFile,
    DownloadFileType,
    DownloadType,
)
from analyses.models import Analysis
from workflows.data_io_utils.filenames import accession_prefix_separated_dir_path
from workflows.data_io_utils.legacy_emg_dbs import (
    LEGACY_DOWNLOAD_TYPE_MAP,
    LEGACY_FILE_FORMATS_MAP,
    LEGACY_PIPELINE_ID_MAP,
    LegacyStudy,
    get_functions_from_api_v1_mongo,
    get_taxonomy_from_api_v1_mongo,
    legacy_emg_db_session,
)
from workflows.ena_utils.ena_api_requests import (
    sync_privacy_state_of_ena_study_and_derived_objects,
    sync_sample_metadata_from_ena,
    sync_study_metadata_from_ena,
)
from workflows.flows.legacy.tasks.make_assembly_from_legacy_emg_db import (
    make_assembly_from_legacy_emg_db,
)
from workflows.flows.legacy.tasks.make_run_from_legacy_emg_db import (
    make_run_from_legacy_emg_db,
)
from workflows.flows.legacy.tasks.make_sample_from_legacy_emg_db import (
    make_sample_from_legacy_emg_db,
)
from workflows.flows.legacy.tasks.make_study_from_legacy_emg_db import (
    make_study_from_legacy_emg_db,
)
from workflows.prefect_utils.flows_utils import django_db_flow as flow
from workflows.prefect_utils.flows_utils import django_db_task as task


@task(retries=4, retry_delay_seconds=[10, 30, 60, 120], cache_policy=NONE)
def sync_legacy_sample_metadata(sample_accession: str) -> None:
    """Retry ENA sample metadata requests after temporary failures."""
    import ena.models

    sync_sample_metadata_from_ena(
        ena.models.Sample.objects.get(accession=sample_accession)
    )


@task(retries=4, retry_delay_seconds=[10, 30, 60, 120], cache_policy=NONE)
def sync_legacy_study_metadata(study_accession: str) -> None:
    """Retry ENA privacy and study metadata requests after temporary failures."""
    import ena.models

    study = ena.models.Study.objects.get(accession=study_accession)
    sync_privacy_state_of_ena_study_and_derived_objects(study)
    sync_study_metadata_from_ena(study)


@task(
    name="Import legacy study",
    task_run_name="Import legacy analyses from study: {mgys}",
    cache_policy=RUN_ID + INPUTS,
    persist_result=True,
    refresh_cache=False,
)
def import_legacy_study(mgys: str, fetch_functions: bool = False) -> None:
    """
    This task will iteratively import analyses (made with MGnify V1-V5 pipelines)
    into the EMG DB.

    It connects to the legacy EMG MySQL and Mongo DBs, but not through Django.

    Functions (functional annotations) are not fetched by default due to this being a very slow
    read operation. Set fetch_functions=True to include them in the import.
    """

    logger = get_run_logger()

    logger.info(f"Importing study {mgys}")
    study_id = int(mgys.upper().lstrip("MGYS"))

    with legacy_emg_db_session() as session:
        study_select_stmt = select(LegacyStudy).where(LegacyStudy.id == study_id)
        legacy_study: LegacyStudy = session.scalar(study_select_stmt)
        logger.info(f"Got legacy study {legacy_study}")
        legacy_biome = legacy_study.biome

        study = make_study_from_legacy_emg_db(
            legacy_study,
            legacy_biome,
            is_private=legacy_study.is_private or False,  # null is_private -> false
        )

        for legacy_analysis in legacy_study.analysis_jobs:
            legacy_sample = legacy_analysis.sample
            sample = make_sample_from_legacy_emg_db(legacy_sample, study)
            sync_legacy_sample_metadata(sample.ena_sample.accession)
            run, assembly = None, None
            if legacy_analysis.run:
                run = make_run_from_legacy_emg_db(legacy_analysis.run, study)
            elif legacy_analysis.assembly:
                assembly = make_assembly_from_legacy_emg_db(
                    legacy_analysis.assembly,
                    study,
                    sample,
                )
            else:
                logger.warning(
                    f"Analysis {legacy_analysis.job_id} has no linked run or assembly to import"
                )

            # External results dir for analysis:
            # Drop the year and month prefix (first two parts), and add the 6-char study prefix.
            # legacy_analysis.result_directory example: 2019/06/ERP108930/version_4.1/ERZ651/008/ERZ651768_FASTA
            # study_prefix: ERP108
            # expected: ERP108/ERP108930/version_4.1/ERZ651/008/ERZ651768_FASTA
            res_dir_parts = Path(legacy_analysis.result_directory).parts
            res_dir_stripped = Path(*res_dir_parts[3:])
            study_prefix = accession_prefix_separated_dir_path(study.first_accession, 6)
            analysis_external_results_dir = Path(study_prefix) / res_dir_stripped

            analysis, created = Analysis.objects.update_or_create(
                id=legacy_analysis.job_id,
                defaults={
                    "study": study,
                    "sample": sample,
                    "results_dir": legacy_analysis.result_directory,
                    "external_results_dir": str(analysis_external_results_dir),
                    "ena_study": study.ena_study,
                    "pipeline_version": LEGACY_PIPELINE_ID_MAP.get(
                        legacy_analysis.pipeline_id
                    ),
                    "run": run,
                    "assembly": assembly,
                },
            )
            analysis.inherit_experiment_type()

            if created:
                logger.info(f"Created analysis {analysis}")
            else:
                logger.warning(f"Updated analysis {analysis}")

            # clear existing downloads in case we are retrying
            analysis.downloads = []
            analysis.save()

            for legacy_download in legacy_analysis.downloads:
                basename = Path(legacy_download.real_name)

                if legacy_download.subdir:
                    path = Path(legacy_download.subdir.subdir) / basename
                else:
                    path = basename

                analysis.add_download(
                    DownloadFile(
                        path=str(path),
                        alias=legacy_download.alias,
                        long_description=legacy_download.description.description,
                        short_description=legacy_download.description.description_label,
                        download_type=LEGACY_DOWNLOAD_TYPE_MAP.get(
                            legacy_download.group_id, DownloadType.OTHER
                        ),
                        download_group="all",
                        file_type=LEGACY_FILE_FORMATS_MAP.get(
                            legacy_download.format_id, DownloadFileType.OTHER
                        ),
                    )
                )

            taxonomy = get_taxonomy_from_api_v1_mongo(analysis.accession)
            analysis.refresh_from_db()
            analysis.annotations[Analysis.TAXONOMIES] = taxonomy
            if (
                fetch_functions
                and not analysis.experiment_type == analysis.ExperimentTypes.AMPLICON
            ):
                functions = get_functions_from_api_v1_mongo(analysis.accession)
                analysis.annotations.update(functions)
            analysis.mark_status(analysis.AnalysisStates.ANALYSIS_STARTED, save=False)
            analysis.mark_status(analysis.AnalysisStates.ANALYSIS_COMPLETED, save=False)
            analysis.mark_status(
                analysis.AnalysisStates.ANALYSIS_ANNOTATIONS_IMPORTED, save=False
            )
            analysis.save()

        sync_legacy_study_metadata(study.ena_study.accession)

        # clear existing downloads in case we are retrying
        study.downloads = []
        study.save()
        for legacy_study_download in legacy_study.study_downloads:
            basename = Path(legacy_study_download.real_name)

            if legacy_study_download.subdir:
                path = Path(legacy_study_download.subdir.subdir) / basename
            else:
                path = basename

            # Construct download group: study_summary.v{version}.{group_type_slug}
            # The subdir contains the version, e.g. "version_5.0/project-summary"
            version = 0
            subdir_str = legacy_study_download.subdir.subdir
            version_match = re.search(r"version_([\d\.]+)", subdir_str)
            if version_match:
                version = version_match.group(1)
            else:
                logger.warning(
                    f"No version found in subdir of file {legacy_study_download.id}, using 0"
                )

            group_type_slug = "unknown"
            if legacy_study_download.group_type:
                group_type_slug = slugify(
                    legacy_study_download.group_type.group_type.lower()
                )

            download_group = (
                f"study_summary.v{version}.{group_type_slug.replace('-', '_')}"
            )

            study.add_download(
                DownloadFile(
                    path=str(path),
                    alias=legacy_study_download.alias,
                    long_description=legacy_study_download.description.description,
                    short_description=legacy_study_download.description.description_label,
                    download_type=LEGACY_DOWNLOAD_TYPE_MAP.get(
                        legacy_study_download.group_id, DownloadType.OTHER
                    ),
                    download_group=download_group,
                    file_type=LEGACY_FILE_FORMATS_MAP.get(
                        legacy_study_download.format_id, DownloadFileType.OTHER
                    ),
                )
            )


@flow(
    name="Import Legacy (pre-V6) Analyses",
    flow_run_name="Import legacy analyses from study: {mgys}",
)
def import_legacy_analyses(mgys: str, fetch_functions: bool = False) -> None:
    """Keep the single-study deployment available."""
    import_legacy_study(mgys=mgys, fetch_functions=fetch_functions)


@flow(
    name="Import all legacy analyses",
    flow_run_name="Import legacy analyses from all known studies",
    task_runner=ThreadPoolTaskRunner(max_workers=10),
)
def import_all_legacy_analyses(fetch_functions: bool = False, mgys_after: int = 0):
    """
    Imports all legacy analyses from all known studies.

    Import up to ten studies concurrently in separate threads.
    Threads share the initialized Django app registry. Completed study tasks are
    cached in Prefect result storage for retries of this flow run. A new
    flow run imports all selected studies again. Failed studies fail the parent
    flow after all study tasks finish.

    :param fetch_functions: Boolean indicating whether to fetch associated
        functions during the import process.
    :type fetch_functions: bool
    :param mgys_after: Only import study ids greater than this number.
    :type mgys_after: int
    :return: None
    """
    logger = get_run_logger()
    with legacy_emg_db_session() as session:
        study_ids_stmt = (
            select(LegacyStudy.id)
            .where(LegacyStudy.id > mgys_after)
            .order_by(LegacyStudy.id.asc())
        )
        study_ids = session.scalars(study_ids_stmt).all()

    logger.info(f"Found {len(study_ids)} legacy studies to import")
    failed_study_accessions = []

    futures = {
        f"MGYS{study_id:08d}": import_legacy_study.submit(
            mgys=f"MGYS{study_id:08d}", fetch_functions=fetch_functions
        )
        for study_id in study_ids
    }
    for mgys, future in futures.items():
        try:
            future.result()
        except Exception:
            logger.exception(f"Failed to import study {mgys}")
            failed_study_accessions.append(mgys)

    if failed_study_accessions:
        create_table_artifact(
            key="failed-legacy-study-imports",
            table=[{"accession": accession} for accession in failed_study_accessions],
            description=f"{len(failed_study_accessions)} studies failed to be imported from legacy EMG DB.",
        )
        raise RuntimeError(
            f"Failed to import {len(failed_study_accessions)} legacy studies: "
            + ", ".join(failed_study_accessions[:10])
            + ". See the failed-legacy-study-imports artifact for the full list."
        )
