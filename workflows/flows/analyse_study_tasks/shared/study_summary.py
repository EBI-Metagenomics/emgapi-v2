from pathlib import Path
from typing import List, Tuple, Union

import click
from mgnify_pipelines_toolkit.analysis.amplicon import (
    study_summary_generator as amplicon_study_summary_generator,
)
from mgnify_pipelines_toolkit.analysis.assembly import (
    study_summary_generator as assembly_study_summary_generator,
)
from mgnify_pipelines_toolkit.analysis.rawreads import (
    study_summary_generator as rawreads_study_summary_generator,
)
from prefect import get_run_logger

from activate_django_first import EMG_CONFIG

from analyses.base_models.with_downloads_models import (
    DownloadFile,
    DownloadFileType,
    DownloadType,
)
from analyses.models import Study
from emgapiv2.config import normalise_mgnify_pipeline_version
from workflows.data_io_utils.file_rules.common_rules import (
    DirectoryExistsRule,
    FileExistsRule,
    FileIsNotEmptyRule,
)
from workflows.data_io_utils.file_rules.nodes import Directory, File
from workflows.ena_utils.ena_accession_matching import (
    INSDC_PROJECT_ACCESSION_GLOB,
    INSDC_STUDY_ACCESSION_GLOB,
)
from workflows.flows.analysis import AnalysisType
from workflows.prefect_utils.dir_context import chdir
from workflows.prefect_utils.flows_utils import (
    django_db_flow as flow,
)
from workflows.prefect_utils.flows_utils import (
    django_db_task as task,
)

STUDY_SUMMARY = "_study_summary"
STUDY_SUMMARY_TSV = STUDY_SUMMARY + ".tsv"
DWCREADY_SUMMARY = "_dwcready"
DWCREADY_CSV = DWCREADY_SUMMARY + ".csv"

STUDY_SUMMARY_GENERATORS = {
    AnalysisType.AMPLICON: amplicon_study_summary_generator,
    AnalysisType.RAWREADS: rawreads_study_summary_generator,
    AnalysisType.ASSEMBLY: assembly_study_summary_generator,
}
PIPELINE_CONFIGS = {
    AnalysisType.AMPLICON: EMG_CONFIG.amplicon_pipeline,
    AnalysisType.RAWREADS: EMG_CONFIG.rawreads_pipeline,
    AnalysisType.ASSEMBLY: EMG_CONFIG.assembly_analysis_pipeline,
}


@flow()
def generate_study_summary_for_pipeline_run(
    mgnify_study_accession: str,
    pipeline_outdir: Path,
    analysis_type: AnalysisType = AnalysisType.AMPLICON,
    completed_runs_filename: str = EMG_CONFIG.amplicon_pipeline.completed_runs_csv,
) -> Union[List[Path], None]:
    """
    Generate a study summary file for an analysis pipeline execution,
    e.g. a run of the V6 Amplicon pipeline on a samplesheet of runs.

    :param mgnify_study_accession: e.g. MGYS0000001
    :param pipeline_outdir: The path to dir where pipeline published results are, e.g. /nfs/my/dir/abcedfg
    :param analysis_type: "amplicon", "rawreads" or "assembly" (different summaries are generated)
    :param completed_runs_filename: E.g. qs_completed_runs.csv, expects to be found in pipeline_outdir
    :return: List of paths to the study summary files generated in the study dir
    """
    study_summary_generator = STUDY_SUMMARY_GENERATORS[analysis_type]
    pipeline_config = PIPELINE_CONFIGS[analysis_type]

    logger = get_run_logger()
    study = Study.objects.get(accession=mgnify_study_accession)

    logger.info(f"Generating study summary for a pipeline execution of {study}")

    # Set the results_dir if it hasn't been set yet, so that it can be used in the summary generator'
    study.set_results_dir_default()

    pipeline_run_dir = Directory(
        path=pipeline_outdir,
        rules=[DirectoryExistsRule],
    )
    summary_dir = Directory(
        path=(
            study.results_dir_path
            / f"{pipeline_config.pipeline_name}_{pipeline_config.pipeline_version}"
            / "summaries"
        ),
    )
    summary_dir.path.mkdir(parents=True, exist_ok=True)
    pipeline_run_dir.files.append(
        File(
            path=pipeline_run_dir.path / completed_runs_filename,
            rules=[FileExistsRule, FileIsNotEmptyRule],
        )
    )
    logger.info(f"Expecting to find taxonomy summaries in {pipeline_run_dir.path}")
    logger.info(f"Using runs from {pipeline_run_dir.files[0].path}")

    summary_generator_kwargs = {}
    if "allow_non_insdc_run_names" in pipeline_config.__dict__:
        summary_generator_kwargs["non_insdc"] = (
            pipeline_config.allow_non_insdc_run_names
        )
    if analysis_type in {AnalysisType.RAWREADS, AnalysisType.AMPLICON}:
        summary_generator_kwargs["runs"] = pipeline_run_dir.files[0].path
        summary_generator_kwargs["analyses_dir"] = pipeline_run_dir.path
    if analysis_type == AnalysisType.ASSEMBLY:
        summary_generator_kwargs["assemblies"] = pipeline_run_dir.files[0].path
        summary_generator_kwargs["study_dir"] = pipeline_run_dir.path
        summary_generator_kwargs["outdir"] = pipeline_run_dir.path
        # TODO: these should be the same shape in MGnify Pipelines Toolkit really...

    logger.info(f"Study summaries will be made in {summary_dir}")
    logger.info(f"Args {summary_generator_kwargs}")

    with chdir(pipeline_run_dir.path):
        with click.Context(study_summary_generator.summarise_analyses) as ctx:
            ctx.invoke(
                study_summary_generator.summarise_analyses,
                output_prefix=f"{str(summary_dir.path)}/{pipeline_run_dir.path.name}",  # e.g. a hash of the samplesheet
                **summary_generator_kwargs,
            )

    generated_files = list(
        summary_dir.path.glob(f"{pipeline_outdir.name}*{STUDY_SUMMARY_TSV}")
    )
    logger.info(f"Study summary generator made files: {generated_files}")
    return generated_files


@flow()
def merge_study_summaries(
    mgnify_study_accession: str,
    analysis_type: AnalysisType = AnalysisType.AMPLICON,
    cleanup_partials: bool = False,
    bludgeon: bool = True,
) -> Union[List[Path], None]:
    """
    Merge multiple study summary files for a study, where each part was made by e.g. a single samplesheet.
    The files will be found in the study's results_dir.

    :param mgnify_study_accession: e.g. MGYS0000001
    :param analysis_type: "amplicon", "rawreads" or "assembly" (different summaries are generated)
    :param cleanup_partials: If True, will also delete the partial study summary files if and when they're merged.
    :param bludgeon: If True, will delete any existing study-level summaries before merging.
    :return: List of paths to the study summary files generated in the study dir
    """
    study_summary_generator = STUDY_SUMMARY_GENERATORS[analysis_type]
    pipeline_config = PIPELINE_CONFIGS[analysis_type]

    logger = get_run_logger()
    study = Study.objects.get(accession=mgnify_study_accession)

    # Set the results_dir if it hasn't been set yet, so that it can be used in the summary generator'
    study.set_results_dir_default()

    study_dir = Directory(
        path=(
            study.results_dir_path
            / f"{pipeline_config.pipeline_name}_{pipeline_config.pipeline_version}"
        ),
        rules=[DirectoryExistsRule],
    )
    summary_dir = Directory(
        path=study_dir.path / "summaries",
        rules=[DirectoryExistsRule],
    )

    logger.info(f"Merging study summaries for {study}, in {summary_dir}")
    logger.debug(f"Glob of dir is {list(summary_dir.path.glob('*'))}")
    existing_merged_files = list(
        study_dir.path.glob(f"{INSDC_PROJECT_ACCESSION_GLOB}{STUDY_SUMMARY_TSV}")
    ) + list(study_dir.path.glob(f"{INSDC_STUDY_ACCESSION_GLOB}{STUDY_SUMMARY_TSV}"))
    if existing_merged_files:
        logger.warning(
            f"{len(existing_merged_files)} study-level summaries already exist in {summary_dir}"
        )
    if bludgeon:
        for existing_merged_file in existing_merged_files:
            logger.warning(f"Deleting {existing_merged_file}")
            existing_merged_file.unlink()

    summary_files = list(summary_dir.path.glob(f"*{STUDY_SUMMARY_TSV}"))
    logger.info(
        f"There appear to be {len(summary_files)} study summary files in {summary_dir.path}"
    )

    logger.info(
        f"Study results_dir, where summaries will be merged, is {study_dir.path}"
    )

    extra_merge_kwargs = {}
    if analysis_type in {AnalysisType.RAWREADS, AnalysisType.AMPLICON}:
        extra_merge_kwargs["analyses_dir"] = summary_dir.path
    if analysis_type == AnalysisType.ASSEMBLY:
        extra_merge_kwargs["study_dir"] = summary_dir.path

    with chdir(summary_dir.path):
        with click.Context(study_summary_generator.merge_summaries) as ctx:
            ctx.invoke(
                study_summary_generator.merge_summaries,
                output_prefix=f"{study_dir.path}/{study.first_accession}",
                **extra_merge_kwargs,
            )

    generated_files = list(
        study_dir.path.glob(f"{study.first_accession}*{STUDY_SUMMARY_TSV}")
    )

    if not generated_files:
        logger.warning(f"No study summary was merged in {study_dir}")
        return []

    if cleanup_partials:
        for file in summary_files:
            logger.info(f"Removing partial study summary file {file}")
            assert not file.name.startswith(
                study.first_accession
            )  # ensure we do not delete merged files
            file.unlink()


@task()
def add_study_summaries_to_downloads(
    mgnify_study_accession: str,
    analysis_type: AnalysisType = AnalysisType.AMPLICON,
):
    """
    Adds study summary files to the download list of a specified study.

    This task processes all summary files available in the study's `results_dir`, matching
    the study's accession and a specific file pattern for study summaries. For each
    summary file found, it determines the database or region being summarized and attempts
    to add the summary file to the available downloads of the study. If a file already
    exists in the downloads list, it skips re-adding the file. The task updates and logs
    the changes for the study downloads once all processing is complete.

    :param mgnify_study_accession: The accession identifier for the study to process.
    """
    pipeline_config = PIPELINE_CONFIGS[
        analysis_type
    ]  # TODO: this will not scale to future pipeline versions

    logger = get_run_logger()
    study = Study.objects.get(accession=mgnify_study_accession)

    # Set the results_dir if it hasn't been set yet, so that it can be used in the summary generator'
    study.set_results_dir_default()

    summary_dir = (
        study.results_dir_path
        / f"{pipeline_config.pipeline_name}_{pipeline_config.pipeline_version}"
    )

    if not summary_dir:
        logger.warning(
            f"Study {study} has no results_dir, so cannot add study summaries to downloads"
        )
        return

    for summary_file in Path(summary_dir).glob(
        f"{study.first_accession}*{STUDY_SUMMARY_TSV}"
    ):
        db_or_region = (
            summary_file.stem.split("_")[1]
            .rstrip(f"_{STUDY_SUMMARY_TSV}")
            .rstrip("asv")
        )
        try:
            study.add_download(
                DownloadFile(
                    path=Path("study-summaries") / summary_file.name,
                    download_type=DownloadType.TAXONOMIC_ANALYSIS,
                    download_group=f"study_summary.{pipeline_config.pipeline_version}.{pipeline_config.pipeline_name}",
                    file_type=DownloadFileType.TSV,
                    short_description=f"Summary of {db_or_region} taxonomies",
                    long_description=f"Summary of {db_or_region} taxonomic assignments, across all runs in the study",
                    alias=summary_file.name,
                )
            )
        except FileExistsError:
            logger.warning(
                f"File {summary_file} already exists in downloads list, skipping"
            )
        logger.info(f"Added {summary_file} to downloads of {study}")


def _get_analysis_source(
    summary_file: Path,
) -> Tuple[Union[str, None], Union[str, None]]:
    if summary_file.stem.endswith(STUDY_SUMMARY):
        analysis_source = summary_file.stem[: -len(STUDY_SUMMARY)].split("_")[1:]
    else:
        analysis_source = []

    if len(analysis_source) == 1:
        return analysis_source[0], None
    elif len(analysis_source) == 2:
        return analysis_source[0], analysis_source[1]
    else:
        return None, None


def _get_download_file(
    analysis_source: str,
    analysis_layer: Union[str, None],
    summary_file: Path,
    study: Study,
) -> Union[DownloadFile, None]:
    if analysis_source in EMG_CONFIG.rawreads_pipeline.taxonomy_analysis_sources:
        return DownloadFile(
            path=Path("study-summaries") / summary_file.name,
            download_type=DownloadType.TAXONOMIC_ANALYSIS,
            download_group=f"study_summary.{analysis_source}",
            file_type=DownloadFileType.TSV,
            short_description=f"Summary of {analysis_source} taxonomies.",
            long_description=f"Summary of {analysis_source} taxonomic assignments, across all runs in the study.",
            alias=summary_file.name,
        )
    if analysis_source in EMG_CONFIG.rawreads_pipeline.function_analysis_sources:
        return DownloadFile(
            path=Path("study-summaries") / summary_file.name,
            download_type=DownloadType.FUNCTIONAL_ANALYSIS,
            download_group=(
                f"study_summary.{analysis_source}"
                if analysis_layer is None
                else f"study_summary.{analysis_source}.{analysis_layer}"
            ),
            file_type=DownloadFileType.TSV,
            short_description=(
                f"Summary of {analysis_source} function"
                if analysis_layer is None
                else f"Summary of {analysis_source} function {analysis_layer}."
            ),
            long_description=f"Summary of {analysis_source} functional assignment {analysis_layer}, across all runs in the study.",
            alias=summary_file.name,
        )


def get_assembly_study_summaries_version_to_publish(
    study: Study, pipeline_versions: List[str]
) -> Union[str, None]:
    """
    Get the newest pipeline version that has study-level summaries in ``asa_{pipeline_version}``.

    The summaries of all versions have the same file names in study-summaries/,
    so only one version is published: the newest one with summaries.
    A version without summaries (e.g. all its ASA analyses failed) is skipped.

    :param study: The Study
    :param pipeline_versions: Candidate MGnify pipeline versions, e.g. ["v6", "v6.1"]
    :return: The version to publish, or None if no version has summaries
    """
    pipeline_config = PIPELINE_CONFIGS[AnalysisType.ASSEMBLY]
    study.set_results_dir_default()
    for pipeline_version in sorted(
        (normalise_mgnify_pipeline_version(version) for version in pipeline_versions),
        key=lambda version: [int(part) for part in version[1:].split(".")],
        reverse=True,
    ):
        study_dir = (
            study.results_dir_path
            / f"{pipeline_config.pipeline_name}_{pipeline_version}"
        )
        if any(study_dir.glob(f"{study.first_accession}*{STUDY_SUMMARY_TSV}")):
            return pipeline_version
    return None


@flow()
def merge_assembly_study_summaries(
    study: Union[Study, str],
    cleanup_partials: bool = False,
    bludgeon: bool = True,
    pipeline_version: str | None = None,
) -> Union[List[Path], None]:
    """
    Merge multiple assembly batch summaries into study-level summaries.

    This is specific to assembly analyses which use batches. The partial
    summaries are created by generate_assembly_batch_summary() with batch-specific
    prefixes (batch UUID prefixes), and this function merges them into study-level
    summaries with the study accession prefix.

    If there are no partial summaries (e.g. a merge already removed them), nothing is merged
    and the existing study-level summaries are kept.

    :param study: The Study object or study accession string
    :param cleanup_partials: If True, delete batch-specific summaries after merging
    :param bludgeon: If True, delete existing study-level summaries before merging
    :param pipeline_version: MGnify pipeline version of the summaries, e.g. "v6" or "v6.1".
        It sets the directory (``asa_{pipeline_version}``). Default: the configured version.
    :return: List of paths to the merged study summary files
    """
    logger = get_run_logger()
    pipeline_config = PIPELINE_CONFIGS[AnalysisType.ASSEMBLY]
    pipeline_version = normalise_mgnify_pipeline_version(
        pipeline_version or pipeline_config.pipeline_version
    )

    # Accept either Study object or accession string
    if isinstance(study, str):
        study = Study.objects.get(accession=study)
    else:
        # Refresh from DB to get the latest results_dir set by batch runs
        study.refresh_from_db()

    # Set the results_dir if it hasn't been set yet, so that it can be used in the summary generator'
    study.set_results_dir_default()

    study_dir_path = (
        study.results_dir_path / f"{pipeline_config.pipeline_name}_{pipeline_version}"
    )
    summary_dir_path = study_dir_path / "summaries"
    # A batch writes its partials here only if some of its ASA analyses completed
    if not summary_dir_path.is_dir():
        logger.warning(f"No partial study summaries for {study} in {summary_dir_path}")
        return []

    study_dir = Directory(path=study_dir_path, rules=[DirectoryExistsRule])
    logger.info(
        f"Study results_dir, where summaries will be merged, is {study_dir.path}"
    )

    summary_dir = Directory(path=summary_dir_path, rules=[DirectoryExistsRule])
    logger.info(f"Merging assembly study summaries for {study}, in {summary_dir}")

    logger.debug(f"Glob of dir is {list(summary_dir.path.glob('*'))}")
    summary_files = list(summary_dir.path.glob(f"*{STUDY_SUMMARY_TSV}"))
    logger.info(
        f"There appear to be {len(summary_files)} study summary files in {summary_dir.path}"
    )
    if not summary_files:
        # Keep the study-level summaries of an earlier merge
        logger.warning(f"No partial study summaries for {study} in {summary_dir_path}")
        return []

    existing_merged_files = list(
        study_dir.path.glob(f"{INSDC_PROJECT_ACCESSION_GLOB}{STUDY_SUMMARY_TSV}")
    ) + list(study_dir.path.glob(f"{INSDC_STUDY_ACCESSION_GLOB}{STUDY_SUMMARY_TSV}"))
    if existing_merged_files:
        logger.warning(
            f"{len(existing_merged_files)} study-level summaries already exist in {summary_dir.path}"
        )
    if bludgeon:
        for existing_merged_file in existing_merged_files:
            logger.warning(f"Deleting {existing_merged_file}")
            existing_merged_file.unlink()

    assembly_summary_generator = STUDY_SUMMARY_GENERATORS[AnalysisType.ASSEMBLY]

    with chdir(summary_dir.path):
        with click.Context(assembly_summary_generator.merge_summaries) as ctx:
            ctx.invoke(
                assembly_summary_generator.merge_summaries,
                output_prefix=f"{study_dir.path}/{study.first_accession}",
                study_dir=summary_dir.path,
            )

    generated_files = list(
        study_dir.path.glob(f"{study.first_accession}*{STUDY_SUMMARY_TSV}")
    )

    if not generated_files:
        logger.warning(f"No study summary was merged in {summary_dir}")
        return []

    if cleanup_partials:
        for file in summary_files:
            logger.info(f"Removing partial study summary file {file}")
            assert not file.name.startswith(
                study.first_accession
            )  # ensure we do not delete merged files
            file.unlink()

    return generated_files


@task()
def add_rawreads_study_summaries_to_downloads(mgnify_study_accession: str):
    logger = get_run_logger()
    pipeline_config = PIPELINE_CONFIGS[AnalysisType.RAWREADS]

    study = Study.objects.get(accession=mgnify_study_accession)

    # Set the results_dir if it hasn't been set yet, so that it can be used in the summary generator'
    study.set_results_dir_default()

    summary_dir = (
        study.results_dir_path
        / f"{pipeline_config.pipeline_name}_{pipeline_config.pipeline_version}"
    )

    study_summary_files = list(
        Path(summary_dir).glob(f"{study.first_accession}*{STUDY_SUMMARY_TSV}")
    )

    for summary_file in study_summary_files:
        analysis_source, analysis_layer = _get_analysis_source(summary_file)
        if analysis_source is None:
            logger.warning(
                f"Study {study} summary file {summary_file} has an unexpeced number of sections in its name"
            )
            continue

        download_file = _get_download_file(
            analysis_source, analysis_layer, summary_file, study
        )
        if download_file is None:
            logger.warning(
                f"Study {study} summary file {summary_file} is not from a recognised source ({analysis_source})"
            )
            continue
        try:
            study.add_download(download_file)
        except FileExistsError:
            logger.warning(
                f"File {summary_file} already exists in downloads list, skipping"
            )
        logger.info(f"Added {summary_file} to downloads of {study}")
    study.save()
    study.refresh_from_db()
    logger.info(
        f"Study download aliases are now {[d.alias for d in study.downloads_as_objects]}."
    )
