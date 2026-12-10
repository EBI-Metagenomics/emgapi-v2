from datetime import timedelta
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd
from django.db.models import Q
from prefect import get_run_logger
from prefect.cache_policies import NONE

from activate_django_first import EMG_CONFIG

import analyses.models
from workflows.data_io_utils.filenames import file_path_shortener
from workflows.data_io_utils.miassembler_utils import (
    miassembler_run_output_dir,
)
from workflows.ena_utils.host_metadata_to_reference_genome import (
    get_reference_genome_for_host,
)
from workflows.flows.analyse_study_tasks.cleanup_pipeline_directories import (
    delete_assemble_study_nextflow_workdir,
)
from workflows.flows.assemble_study_tasks.miassembler_reports import (
    load_assembled_runs_report,
    load_coverage_report,
    load_qc_failed_runs_report,
)
from workflows.prefect_utils.analyses_models_helpers import mark_assembly_status
from workflows.prefect_utils.build_cli_command import cli_command
from workflows.prefect_utils.flows_utils import django_db_flow as flow
from workflows.prefect_utils.flows_utils import django_db_task as task
from workflows.prefect_utils.slurm_flow import (
    run_cluster_job,
)
from workflows.prefect_utils.slurm_policies import (
    ResubmitIfFailedPolicy,
)


@task
def get_reference_genome(
    reads_study: analyses.models.Study,
) -> Optional[str]:
    logger = get_run_logger()
    first_run_with_host_taxon = reads_study.runs.filter(
        Q(
            **{
                f"metadata__{analyses.models.Run.CommonMetadataKeys.HOST_TAX_ID}__isnull": False
            }
        )
        | Q(
            **{
                f"metadata__{analyses.models.Run.CommonMetadataKeys.HOST_SCIENTIFIC_NAME}__isnull": False
            }
        )
    ).first()
    if not first_run_with_host_taxon:
        logger.warning(f"Found no run in {reads_study} with host taxon info")
        return None
    logger.info(
        f"Using run {first_run_with_host_taxon} for determining host reference genome"
    )

    reference_genome = None
    host_taxon = first_run_with_host_taxon.metadata.get(
        analyses.models.Run.CommonMetadataKeys.HOST_TAX_ID
    ) or first_run_with_host_taxon.metadata.get(
        analyses.models.Run.CommonMetadataKeys.HOST_SCIENTIFIC_NAME
    )
    if host_taxon:
        logger.info(f"Host taxon is {host_taxon}")
        reference_genome = get_reference_genome_for_host(str(host_taxon))
        logger.info(f"Reference genome will be: {reference_genome}")

    return reference_genome.reference_genome if reference_genome else None


@task
def update_assembly_metadata(
    nextflow_outdir: Path,
    assembly: analyses.models.Assembly,
    assembler_name: str,
    assembler_version: str,
) -> None:
    """
    Update assembly with post-assembly metadata like assembler and coverage.
    The assembler is taken from miassembler's assembled_runs.csv report,
    since that records the assembler (and version) that actually ran.
    """
    logger = get_run_logger()
    run_accession = assembly.runs_label
    study_accession = assembly.reads_study.ena_study.accession

    assembly.assembler, _ = analyses.models.Assembler.objects.get_or_create(
        name=assembler_name.lower(), version=assembler_version
    )
    logger.info(f"Assembler of {assembly} is {assembly.assembler}")

    assembly.dir = str(
        miassembler_run_output_dir(nextflow_outdir, study_accession, run_accession)
    )
    assembly.save()
    logger.info(f"Assembly directory is {assembly.dir}")

    coverage_report_path = Path(assembly.dir) / Path(
        f"assembly/{assembly.assembler.name.lower()}/{assembly.assembler.version}/coverage/{run_accession}_coverage.json"
    )
    coverage_report = load_coverage_report(coverage_report_path)
    assembly.update_coverage_metadata_from_report(coverage_report)
    logger.info(f"Assembly metadata of {assembly} is now {assembly.metadata}")


@task
def update_assemblers_and_contaminant_ref_of_assemblies_from_samplesheet(
    samplesheet_df: pd.DataFrame,
):
    """
    Updates the assemblers and contaminant reference associated with each assembly, based on what is in the samplesheet.
    This is done because a samplesheet CSV may have been edited since first created.
    :param samplesheet_df: Pandas dataframe of the samplesheet content
    :return:
    """
    logger = get_run_logger()
    for _, assembly_row in samplesheet_df.iterrows():
        latest_assembly: analyses.models.Assembly = (
            analyses.models.Assembly.objects.filter(
                runs__ena_accessions__0=assembly_row["reads_accession"]
            )
            .order_by("-created_at")
            .first()
        )
        if not latest_assembly:
            logger.warning(
                f"Could not find unique assembly for {assembly_row['reads_accession']}"
            )
            continue

        update = False
        try:
            assembler_in_samplesheet = assembly_row["assembler"]
            latest_assembly.assembler = (
                analyses.models.Assembler.objects.filter(
                    name__iexact=assembler_in_samplesheet
                )
                .order_by("-version")
                .first()
            )
            update = True
        except KeyError:
            logger.warning("Could not find assembler in samplesheet")

        try:
            contaminant_reference = assembly_row.get("contaminant_reference")
            if contaminant_reference and not pd.isna(contaminant_reference):
                latest_assembly.metadata[
                    analyses.models.Assembly.CommonMetadataKeys.CONTAMINANT_REFERENCE
                ] = contaminant_reference
                update = True
        except KeyError:
            logger.warning("Could not find contaminant reference in samplesheet")

        if update:
            latest_assembly.save()


@task(task_run_name="Assemble {samplesheet_csv}", cache_policy=NONE, log_prints=True)
def run_assembler_for_samplesheet(
    mgnify_study: analyses.models.Study,
    samplesheet_csv: Path,
    samplesheet_hash: str,
    workdir: Optional[Path],
    outdir: Optional[Path],
):
    if workdir is None:
        workdir = (
            Path(f"{EMG_CONFIG.slurm.default_nextflow_workdir}")
            / Path(f"{mgnify_study.ena_study.accession}")
            / f"{EMG_CONFIG.assembler.pipeline_name}_{EMG_CONFIG.assembler.pipeline_version}"
            / samplesheet_hash
        )
    if outdir is None:
        outdir = (
            Path(f"{EMG_CONFIG.slurm.default_workdir}")
            / Path(f"{mgnify_study.ena_study.accession}")
            / f"{EMG_CONFIG.assembler.pipeline_name}_{EMG_CONFIG.assembler.pipeline_version}"
            / samplesheet_hash
        )

    samplesheet_df = pd.read_csv(samplesheet_csv, sep=",")
    assemblies: Iterable[analyses.models.Assembly] = (
        mgnify_study.assemblies_reads.filter(
            runs__ena_accessions__0__in=samplesheet_df["reads_accession"]
        )
    )
    logger = get_run_logger()

    update_assemblers_and_contaminant_ref_of_assemblies_from_samplesheet(samplesheet_df)

    for assembly in assemblies:
        # Mark assembly as started
        mark_assembly_status(
            assembly,
            status=assembly.AssemblyStates.ASSEMBLY_STARTED,
            unset_statuses=[
                assembly.AssemblyStates.ASSEMBLY_BLOCKED,
                assembly.AssemblyStates.ASSEMBLY_FAILED,
            ],
        )

    nextflow_outdir = outdir
    nextflow_outdir.mkdir(parents=True, exist_ok=True)
    assembled_runs_csv = nextflow_outdir / Path("assembled_runs.csv")

    nextflow_workdir = workdir
    nextflow_workdir.mkdir(parents=True, exist_ok=True)

    command = cli_command(
        [
            ("nextflow", "run", EMG_CONFIG.assembler.pipeline_repo),
            ("-r", EMG_CONFIG.assembler.pipeline_git_revision),
            "-latest",  # Pull changes from GitHub
            ("-profile", EMG_CONFIG.assembler.pipeline_nf_profile),
            ("-config", EMG_CONFIG.assembler.pipeline_config_file),
            "-resume",
            ("--samplesheet", samplesheet_csv),
            mgnify_study.is_private and "--private_study",
            EMG_CONFIG.assembler.has_fire_access and "--use_fire_download",
            ("--outdir", nextflow_outdir),
            ("-work-dir", nextflow_workdir),
            EMG_CONFIG.slurm.use_nextflow_tower and "-with-tower",
        ]
    )

    assembled_run_accessions: list[str] = []
    assemblers_by_run: dict[str, tuple[str, str]] = {}
    try:
        run_cluster_job(
            name=f"Assemble study {mgnify_study.ena_study.accession} via samplesheet {file_path_shortener(samplesheet_csv, 1, 15, True)}",
            command=command,
            expected_time=timedelta(days=EMG_CONFIG.assembler.pipeline_time_limit_days),
            memory=f"{EMG_CONFIG.assembler.nextflow_master_job_memory_gb}G",
            environment="ALL,TOWER_ACCESS_TOKEN,TOWER_WORKSPACE_ID",
            input_files_to_hash=[samplesheet_csv],
            resubmit_policy=ResubmitIfFailedPolicy,
            working_dir=nextflow_outdir,
        )
    except Exception:
        for assembly in assemblies:
            mark_assembly_status(
                assembly, status=analyses.models.Assembly.AssemblyStates.ASSEMBLY_FAILED
            )
        raise
    else:
        # The pipeline produces top level end of execution reports, which contain
        # the list of the runs that were assembled, and those that were not.
        # For more information: https://github.com/EBI-Metagenomics/miassembler?tab=readme-ov-file#top-level-reports

        # QC failed / not assembled runs: qc_failed_runs.csv
        # Assembled runs: assembled_runs.csv

        qc_failed_csv = nextflow_outdir / Path("qc_failed_runs.csv")
        qc_failed_runs = {}  # Stores {run_accession, qc_fail_reason}

        if qc_failed_csv.is_file():
            qc_failed_runs_report = load_qc_failed_runs_report(qc_failed_csv)
            qc_failed_runs = dict(
                zip(
                    qc_failed_runs_report["run_accession"],
                    qc_failed_runs_report["reason"],
                )
            )

        # miassembler does not write assembled_runs.csv (or writes it empty) when no
        # run gets through pre-assembly QC. That is a valid outcome, not a pipeline failure.
        all_runs_qc_failed = bool(qc_failed_runs) and all(
            assembly.runs_label in qc_failed_runs for assembly in assemblies
        )

        if assembled_runs_csv.is_file():
            assembled_runs_report = load_assembled_runs_report(assembled_runs_csv)
            if assembled_runs_report.empty and not all_runs_qc_failed:
                raise RuntimeError(
                    "miassembler reported no successful assemblies; "
                    f"refusing to continue with {samplesheet_csv}."
                )
            assembled_run_accessions = list(assembled_runs_report["run_accession"])
            assemblers_by_run = {
                record["run_accession"]: (
                    record["assembler_name"],
                    record["assembler_version"],
                )
                for record in assembled_runs_report.to_dict("records")
            }
        elif all_runs_qc_failed:
            logger.warning(
                f"No {assembled_runs_csv} file, but every run in {samplesheet_csv} "
                f"failed pre-assembly QC according to {qc_failed_csv}."
            )
        else:
            for assembly in assemblies:
                mark_assembly_status(
                    assembly,
                    status=analyses.models.Assembly.AssemblyStates.ASSEMBLY_FAILED,
                    reason=f"The miassembler output is missing the {assembled_runs_csv} file.",
                )
            raise Exception(
                f"Missing end of execution assembled runs csv file. Expected path {assembled_runs_csv}."
            )

        assembled_runs = set(assembled_run_accessions)

        for assembly in assemblies:
            if assembly.runs_label in qc_failed_runs:
                mark_assembly_status(
                    assembly,
                    status=analyses.models.Assembly.AssemblyStates.PRE_ASSEMBLY_QC_FAILED,
                    reason=qc_failed_runs[assembly.runs_label],
                )
            elif assembly.runs_label in assembled_runs:
                mark_assembly_status(
                    assembly,
                    status=analyses.models.Assembly.AssemblyStates.ASSEMBLY_COMPLETED,
                    unset_statuses=[assembly.AssemblyStates.ASSEMBLY_FAILED],
                )
                assembler_name, assembler_version = assemblers_by_run[
                    assembly.runs_label
                ]
                update_assembly_metadata(
                    nextflow_outdir, assembly, assembler_name, assembler_version
                )
            else:
                mark_assembly_status(
                    assembly,
                    status=analyses.models.Assembly.AssemblyStates.ASSEMBLY_FAILED,
                    reason="The assembly is missing from the pipeline end-of-run reports",
                )
        delete_assemble_study_nextflow_workdir(
            nextflow_workdir, [a.id for a in assemblies]
        )
    finally:
        # output list of assembled runs
        logger.info("Assembled runs: " + ",".join(assembled_run_accessions))


@flow(flow_run_name="Assemble {samplesheet_csv} without parent", persist_result=True)
def run_standalone_assembler_for_samplesheet(
    mgys_study_accession: str, samplesheet_csv: Path, samplesheet_hash: str
):
    """
    This flow is designed to be deployed as a top-level flow, to run an arbitrary samplesheet.
    It will assemble the samplesheet and update the DB metadata.
    It acts as if the samplesheet were being assembled within a parent flow.

    :param mgys_study_accession: E.g. MGYS000001
    :param samplesheet_csv: E.g. /nfs/my/dir/samplesheet2_abcd1234.csv
    :param samplesheet_hash: E.g. abcd1234 – this hash is used by other parts of automation e.g. the workdir
    :return: None
    """
    workdir = (
        Path(EMG_CONFIG.slurm.default_workdir) / f"{mgys_study_accession}_miassembler"
    )
    study = analyses.models.Study.objects.get(accession=mgys_study_accession)
    run_assembler_for_samplesheet(
        study, samplesheet_csv, samplesheet_hash, workdir, None
    )
