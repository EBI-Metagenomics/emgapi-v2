import csv
from pathlib import Path
from textwrap import dedent as _
from typing import List, Optional

from prefect import get_run_logger, suspend_flow_run
from prefect.artifacts import create_table_artifact
from prefect.input import RunInput
from pydantic import Field

from activate_django_first import EMG_CONFIG

import analyses.models
from analyses.pipeline_versions import V6_FAMILY_PATTERN
from emgapiv2.config import normalise_mgnify_pipeline_version
from workflows.ena_utils.ena_api_requests import (
    get_study_accession_for_assembly,
    get_study_assemblies_from_ena,
)
from workflows.ena_utils.webin_owner_utils import validate_and_set_webin_owner
from workflows.flows.analyse_study_tasks.shared.copy_v6_pipeline_results import (
    copy_v6_study_summaries,
)
from workflows.flows.analyse_study_tasks.shared.study_summary import (
    get_assembly_study_summaries_version_to_publish,
)
from workflows.flows.analysis import AnalysisType
from workflows.flows.analysis.assembly.tasks.add_assembly_study_summaries_to_downloads import (
    add_assembly_study_summaries_to_downloads,
)
from workflows.flows.analysis.assembly.tasks.assembly_analysis_pipeline_batch_study_summary_generator import (
    generate_assembly_analysis_pipeline_summary,
)
from workflows.flows.analysis.assembly.tasks.copy_out_of_production_assembly_analysis_results import (
    copy_out_of_production_assembly_analysis_results,
)
from workflows.flows.analysis.assembly.tasks.create_analyses_for_assemblies import (
    create_analyses_for_assemblies,
)
from workflows.flows.analysis.assembly.tasks.process_import_results import (
    exclude_failed_analyses,
    mark_analyses_with_failed_status,
)
from workflows.flows.analysis.assembly.tasks.set_post_assembly_analysis_states import (
    set_asa_analysis_states,
)
from workflows.flows.analysis.assembly.tasks.validate_and_import import (
    validate_and_import_analyses,
)
from workflows.flows.analysis.pipeline_versions import (
    get_current_pipeline_version_for_experiment_type,
)
from workflows.flows.assemble_study import get_biomes_as_choices
from workflows.flows.shared.study_tasks import get_or_create_mgnify_study
from workflows.models import Analysis, AssemblyAnalysisPipeline
from workflows.prefect_utils.analyses_models_helpers import (
    add_study_watchers,
    get_users_as_choices,
)
from workflows.prefect_utils.flows_utils import (
    django_db_flow as flow,
)


@flow(
    name="Import out-of-production assembly analysis results",
    flow_run_name="Import out-of-production assembly analysis results: {results_dir}",
)
def import_out_of_production_assembly_analysis_results(
    results_dir: str,
    samplesheet_path: str,
):
    """
    Import assembly analysis results that were generated outside of production.

    This flow takes samplesheet, a path to out-of-production ASA/VIRify/MAP results and:
    1. Creates/fetches the required database models (study, assemblies and analyses)
    2. Validates that the results match the samplesheet and expected folder structure
    3. Imports the pipeline results into the production system
    4. Triggers study summary creation and file copying

    :param results_dir: Path to the directory containing out-of-production results.
                        Should contain folders: asa/, virify/, map/
    :param samplesheet_path: Path to the samplesheet CSV used for the out-of-production run.
    """
    logger = get_run_logger()
    # The results must be from the configured pipeline version (e.g. v6.1: ASA 6.1.0, VIRify 4.1.x, MAP 5.0.x),
    # because they are validated with the schemas of that version. Earlier versions are not supported.
    pipeline_version = get_current_pipeline_version_for_experiment_type(
        analyses.models.Analysis.ExperimentTypes.ASSEMBLY
    )
    results_path = Path(results_dir)
    samplesheet_path = Path(samplesheet_path)

    if not results_path.exists():
        raise FileNotFoundError(f"Results directory does not exist: {results_dir}")

    if not samplesheet_path.is_file():
        raise FileNotFoundError(f"Samplesheet file does not exist: {samplesheet_path}")

    logger.info(
        f"Starting import of out-of-production assembly analysis results from {results_dir}"
    )

    # =========================================================================
    # STEP 1: Parse samplesheet structure and extract assembly accessions
    # =========================================================================
    logger.info(
        "Step 1: Parsing samplesheet structure and extracting assembly accessions..."
    )

    assembly_accessions = _parse_and_validate_samplesheet(samplesheet_path)
    logger.info(
        f"Extracted {len(assembly_accessions)} assembly accessions from samplesheet"
    )

    create_table_artifact(
        key="out-of-production-assembly-accessions",
        table=[{"assembly_accession": acc} for acc in assembly_accessions],
        description=_(f"""\
            Assembly accessions extracted from the samplesheet at `{samplesheet_path}`,
            for the out-of-production import from `{results_dir}`.
            """),
    )

    # =========================================================================
    # STEP 2: Determine study accession and validate samplesheet is single-study
    # =========================================================================
    logger.info("Step 2: Determining study accession for samplesheet assemblies...")

    # Find study accession for each assembly accession in the samplesheet
    study_accessions = set()
    for assembly_accession in assembly_accessions:
        study_accession = get_study_accession_for_assembly(assembly_accession)
        study_accessions.add(study_accession)

    if len(study_accessions) > 1:
        raise ValueError(
            f"Samplesheet contains assemblies from multiple studies: {study_accessions}. "
            "Please provide a samplesheet with assemblies from a single study."
        )

    study_accession = study_accessions.pop()

    # =========================================================================
    # STEP 3: Validate filesystem and results structure
    # =========================================================================
    logger.info("Step 3: Validating results structure and consistency...")
    _validate_results_structure(results_path, assembly_accessions)

    # =========================================================================
    # STEP 4: Create/fetch Study, Assemblies and related objects, set Biome
    # =========================================================================
    logger.info("Step 4: Creating/fetching study and related models...")

    # Process the study and its assemblies
    logger.info(f"Processing study accession: {study_accession}")
    mgnify_study_id = get_or_create_mgnify_study(study_accession)
    mgnify_study = analyses.models.Study.objects.get(id=mgnify_study_id)
    ena_study = mgnify_study.ena_study

    if mgnify_study.is_private:
        logger.info(f"{mgnify_study} is a private study.")

    # Run this function to fetch related runs/samples for this study and save them in the DB
    # TODO: this hardcoded limit is duplicated in other places in the codebase. We should
    #  either adjust it or refactor these limits to use a shared, better structure.
    get_study_assemblies_from_ena(mgnify_study.ena_study.accession, limit=10000)

    # Suspend if biome is needed, or if the study is private and has no webin submitter set yet
    needs_biome = not mgnify_study.biome
    needs_webin = mgnify_study.is_private and not ena_study.webin_submitter

    if needs_biome or needs_webin:
        BiomeChoices = get_biomes_as_choices()
        UserChoices = get_users_as_choices()

        class ImportAssemblyAnalysisInput(RunInput):
            biome: BiomeChoices
            watchers: Optional[List[UserChoices]] = Field(
                None,
                description="Admin users watching this study will get status notifications.",
            )
            webin_owner: Optional[str] = Field(
                None,
                description="Webin ID of study owner, if data is private. Can be left as None if public.",
            )

        initial_data = {}
        if not needs_biome:
            initial_data["biome"] = BiomeChoices[str(mgnify_study.biome.path)]

        ingest_analysis_input: ImportAssemblyAnalysisInput = suspend_flow_run(
            wait_for_input=ImportAssemblyAnalysisInput.with_initial_data(
                **initial_data,
                description=_(f"""\
                        **Import Out-of-Production Assembly Analysis Results**
                        Importing Assembly Analysis results for study {study_accession} generated outside of MGnify automation {pipeline_version.label}\
                        produced by [Assembly Analysis Pipeline {pipeline_version.label}](https://github.com/EBI-Metagenomics/assembly-analysis-pipeline).

                        {"**Biome tagger** Please select a Biome for the entire study " + f"[{ena_study.accession}: {ena_study.title}](https://www.ebi.ac.uk/ena/browser/view/{ena_study.accession})." if needs_biome else f"Biome is already set to {mgnify_study.biome} — change here if needed."}

                        {"**Webin owner** The study is private. Please provide the Webin account ID of the study owner so they can view their study." if needs_webin else ""}
                        """),
            ),
            timeout=EMG_CONFIG.slurm.default_flow_suspend_awaiting_input_timeout_secs,
        )

        biome = analyses.models.Biome.objects.get(path=ingest_analysis_input.biome.name)
        mgnify_study.biome = biome
        mgnify_study.save()
        logger.info(f"MGnify study {mgnify_study.accession} has biome {biome.path}.")

        if ingest_analysis_input.watchers:
            add_study_watchers(mgnify_study, ingest_analysis_input.watchers)

        validate_and_set_webin_owner(ena_study, ingest_analysis_input.webin_owner)
        mgnify_study.refresh_from_db()
    else:
        logger.info(
            f"Biome {mgnify_study.biome} was already set for this study. If a change is needed, do so in the DB Admin Panel."
        )
        logger.info(
            f"MGnify study has watchers: {mgnify_study.watchers.values_list('username', flat=True)}. Add more in the DB Admin Panel if needed."
        )

    if mgnify_study.is_private and not mgnify_study.webin_submitter:
        raise ValueError(
            f"Study {mgnify_study.accession} is private, but no webin owner was provided."
        )

    # =========================================================================
    # STEP 5: Create Analysis objects
    # =========================================================================
    logger.info("Step 5: Creating Analysis objects for all assemblies...")
    exported_analyses = create_analyses_for_assemblies(
        mgnify_study.id,
        assembly_accessions,
        pipeline=pipeline_version,
    )

    # =========================================================================
    # STEP 6: Validate and Import Pipeline Results
    # =========================================================================
    logger.info("Step 6: Validating and importing pipeline results...")

    exported_analysis_ids = [analysis.id for analysis in exported_analyses]

    logger.info("Setting ASA analysis states based on the end-of-execution reports...")
    set_asa_analysis_states(
        results_path / AssemblyAnalysisPipeline.ASA.value,
        exported_analysis_ids,
    )

    logger.info("Processing ASA results...")
    import_out_of_production_analysis_results(
        exported_analysis_ids,
        results_path,
        AssemblyAnalysisPipeline.ASA,
    )

    logger.info("Processing VIRify results...")
    import_out_of_production_analysis_results(
        exported_analysis_ids,
        results_path,
        AssemblyAnalysisPipeline.VIRIFY,
    )

    logger.info("Processing MAP results...")
    import_out_of_production_analysis_results(
        exported_analysis_ids,
        results_path,
        AssemblyAnalysisPipeline.MAP,
    )

    # =========================================================================
    # STEP 7: Finalize study and create summaries
    # =========================================================================
    logger.info("Step 7: Finalizing study and creating summaries...")

    # No batch partials to merge here, so write the study-level summaries
    # straight to where downloads and copying expect them.
    mgnify_study.set_results_dir_default()
    pipeline_config = EMG_CONFIG.assembly_analysis_pipeline
    summaries_pipeline_version = normalise_mgnify_pipeline_version(
        pipeline_version.value
    )
    # Only the published analyses: STEP 6 recorded the failures
    published_assembly_accessions = [
        analysis.assembly.first_accession
        for analysis in exclude_failed_analyses(
            Analysis.objects.filter(id__in=exported_analysis_ids)
        ).select_related("assembly")
    ]
    generate_assembly_analysis_pipeline_summary(
        study_accession=mgnify_study.accession,
        asa_workspace=results_path / AssemblyAnalysisPipeline.ASA.value,
        assembly_accessions=published_assembly_accessions,
        output_dir=mgnify_study.results_dir_path
        / f"{pipeline_config.pipeline_name}_{summaries_pipeline_version}",
    )

    # Same publication rule as the study finalization: the newest version with summaries
    published_pipeline_version = get_assembly_study_summaries_version_to_publish(
        mgnify_study, [summaries_pipeline_version]
    )
    if published_pipeline_version is None:
        logger.warning("No study summaries were made. Skipping publication.")
    else:
        add_assembly_study_summaries_to_downloads(
            mgnify_study.accession, pipeline_version=published_pipeline_version
        )
        logger.info("Added study summaries to downloads")

        copy_v6_study_summaries(
            mgnify_study.accession,
            analysis_type=AnalysisType.ASSEMBLY,
            pipeline_version=published_pipeline_version,
        )
        logger.info(f"Copied {published_pipeline_version} study summaries")

    # =========================================================================
    # STEP 8: Copy results files to production locations
    # =========================================================================
    logger.info("Step 8: Copying results to production locations...")
    copy_out_of_production_assembly_analysis_results(
        study_id=mgnify_study.id,
        results_dir=results_path,
        analysis_ids=exported_analysis_ids,
        timeout=14400,
    )

    mgnify_study.refresh_from_db()
    mgnify_study.features.has_v6_analyses = mgnify_study.analyses.filter(
        pipeline_version__iregex=V6_FAMILY_PATTERN, is_ready=True
    ).exists()
    mgnify_study.save()

    has_ready_imported_analyses = mgnify_study.analyses.filter(
        pipeline_version=pipeline_version, is_ready=True
    ).exists()
    if not has_ready_imported_analyses:
        # This flow exists specifically to import out-of-production assembly
        # analyses, so ending up with none ready means something went very wrong
        raise RuntimeError(
            f"Study {mgnify_study.accession} has no ready {pipeline_version.label} analyses after import."
        )

    logger.info(f"Ingestion complete for study {mgnify_study.accession}")


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================


def _parse_and_validate_samplesheet(samplesheet_path: Path) -> list[str]:
    """
    Parse the samplesheet CSV to extract assembly accessions and validate required columns.

    Expected samplesheet format (CSV with header):
        sample,assembly_fasta,contaminant_reference,human_reference,phix_reference
        ERZ18440741,/path/to/ERZ18440741.fa.gz,<contaminant_ref>,<human_ref>,<phix_ref>
        ERZ18545484,/path/to/ERZ18545484.fa.gz,<contaminant_ref>,<human_ref>,<phix_ref>

    The "sample" column contains the assembly accession (e.g., ERZ format).
    "sample" and "assembly_fasta" columns are required, others are optional.

    :param samplesheet_path: Path to the samplesheet file
    :return: List of assembly accessions extracted from the samplesheet
    :raises: ValueError if samplesheet format is invalid
    """
    logger = get_run_logger()
    assembly_accessions = []

    try:
        with open(samplesheet_path, "r") as f:
            reader = csv.DictReader(f)

            if reader.fieldnames is None:
                raise ValueError("Samplesheet appears to be empty")

            actual_columns = set(reader.fieldnames)

            required_columns = {"sample", "assembly_fasta"}

            if not required_columns.issubset(actual_columns):
                raise ValueError(
                    f"Samplesheet is missing required columns: {required_columns - actual_columns}"
                )

            for row in reader:
                assembly_acc = row["sample"]
                if assembly_acc:
                    assembly_accessions.append(assembly_acc)
                    logger.debug(f"Parsed assembly accession: {assembly_acc}")

    except Exception as e:
        raise ValueError(f"Error parsing samplesheet {samplesheet_path}: {e}")

    if not assembly_accessions:
        raise ValueError(
            f"No assembly accessions found in samplesheet {samplesheet_path}"
        )

    return assembly_accessions


def _validate_results_structure(
    results_path: Path,
    assemblies_accessions: list[str],
) -> None:
    """
    Validate that the results directory structure matches expected format.

    Checks for:
    - ASA output subdirectory
    - VIRify output subdirectory
    - MAP output subdirectory
    - Subdirectories for each assembly accession within the ASA and MAP output directories.
      A missing VIRify assembly folder is not an error: VIRify made no results for that
      assembly (see ``VirifyResultSchema.has_results``).

    :param results_path: Path to results directory
    :param assemblies_accessions: List of expected assembly accessions
    :raises: FileNotFoundError if critical validation fails
    """
    logger = get_run_logger()

    logger.info("Validating results structure...")
    logger.info(f"Expected {len(assemblies_accessions)} assemblies")

    # Check for expected subdirectories
    expected_dirs = {
        pipeline: results_path / pipeline.value for pipeline in AssemblyAnalysisPipeline
    }

    for pipeline, pipeline_path in expected_dirs.items():
        if not pipeline_path.exists():
            raise FileNotFoundError(
                f"Pipeline directory {pipeline.value} not found at {pipeline_path}."
            )
        else:
            logger.info(f"Found {pipeline.value} results directory: {pipeline_path}")
        if pipeline == AssemblyAnalysisPipeline.VIRIFY:
            continue
        for assembly_acc in assemblies_accessions:
            assembly_results_folder = pipeline_path / assembly_acc
            if not assembly_results_folder.exists():
                raise FileNotFoundError(
                    f"Results folder {assembly_results_folder} not found."
                )


@flow(
    flow_run_name="Import out-of-production generated analysis results: {pipeline_type}",
    retries=2,
    retry_delay_seconds=60,
)
def import_out_of_production_analysis_results(
    analysis_ids: list[int],
    results_path: Path,
    pipeline_type: AssemblyAnalysisPipeline,
) -> None:
    """
    Import out-of-production assembly analysis results of one pipeline.

    It processes only the analyses that can still be published: not marked ANALYSIS_QC_FAILED
    by the ASA reports or by an earlier pipeline. For each analysis, it validates the results
    with the pipeline schema and imports them if they are valid (``validate_and_import``).
    It marks the analyses with results that are not valid (or an import error) as
    ANALYSIS_QC_FAILED. An analysis without results (e.g. VIRify found no viral sequence)
    is not a failure.

    :param analysis_ids: IDs of the Analysis objects to process
    :param results_path: Path to the directory containing out-of-production results
                        (should contain folders: asa/, virify/, map/)
    :param pipeline_type: The pipeline type (ASA, VIRify, or MAP)
    """
    # Not failed by the ASA reports or by an earlier pipeline
    analyses = list(
        exclude_failed_analyses(
            Analysis.objects.filter(id__in=analysis_ids)
        ).select_related("assembly")
    )
    base_path = results_path / pipeline_type.value
    if not base_path.exists():
        raise FileNotFoundError(
            f"Results directory for the {pipeline_type} does not exist: {base_path}"
        )
    results = validate_and_import_analyses(analyses, pipeline_type, base_path)
    mark_analyses_with_failed_status(results, pipeline_type)
