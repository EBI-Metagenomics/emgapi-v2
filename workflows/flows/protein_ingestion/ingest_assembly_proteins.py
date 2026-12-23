from django.db import OperationalError
from prefect import get_client, get_run_logger
from prefect.deployments import run_deployment
from prefect.runtime import flow_run
from psycopg.errors import QueryCanceled

from activate_django_first import EMG_CONFIG

from proteins.ingestion import assembly_analyses
from proteins.ingestion.assembly_analyses import IngestionResult
from workflows.prefect_utils.flows_utils import django_db_flow as flow
from workflows.prefect_utils.flows_utils import django_db_task as task

CHUNK_DEPLOYMENT = (
    "ingest-assembly-proteins-chunk/ingest_assembly_proteins_chunk_deployment"
)
INGESTION_SWITCH = "protein_ingestion_enabled"


def protein_ingestion_enabled() -> bool:
    """Whether the Prefect variable protein_ingestion_enabled is true. Off if it is not set."""
    # Filtered, not read by name: the client retries a 404, the answer for a variable that is not set.
    with get_client(sync_client=True) as client:
        response = client.request(
            "POST",
            "/variables/filter",
            json={"variables": {"name": {"any_": [INGESTION_SWITCH]}}},
        )
    return any(variable["value"] is True for variable in response.json())


class IngestionFailed(Exception):
    """At least one analysis of a chunk failed."""


def canceled_by_timeout(task, task_run, state) -> bool:
    """Whether the task failed at the statement timeout, as when it waited on another job's new proteins, which has likely committed since."""
    try:
        state.result()
    except OperationalError as e:
        # Django's cursor raises psycopg's error as its own, with the original as the cause.
        return isinstance(e.__cause__, QueryCanceled)
    except Exception:
        return False
    return False


@task(
    task_run_name="Ingest the proteins of {analysis_accession}",
    retries=5,
    retry_condition_fn=canceled_by_timeout,
)
def ingest_analysis_task(analysis_accession: str) -> IngestionResult:
    return assembly_analyses.ingest_analysis(analysis_accession)


@flow(flow_run_name="Ingest assembly proteins")
def ingest_assembly_proteins(study_accession: str | None = None) -> int:
    """Finds the pending assembly analyses, and starts one chunk flow for each chunk. Does not wait.

    run_assembly_batch starts it once it has synced the batch's results.
    Run it by hand to ingest existing analyses, of all studies or of one.
    It does nothing unless the Prefect variable protein_ingestion_enabled is true.

    :param study_accession: An MGYS accession, to ingest only its analyses.
    :return: The number of chunks started.
    """
    logger = get_run_logger()
    # Checked here too, for a listing started by hand, or queued before the ingestion was switched off.
    if not protein_ingestion_enabled():
        logger.info(
            f"Protein ingestion is off: the Prefect variable {INGESTION_SWITCH} is not true"
        )
        return 0
    pending = assembly_analyses.find_pending_analyses(study_accession)
    chunks = assembly_analyses.chunk_by_study(
        pending, EMG_CONFIG.proteins.ingestion_chunk_size
    )
    for chunk in chunks:
        run_deployment(
            name=CHUNK_DEPLOYMENT,
            parameters={"analysis_accessions": chunk},
            timeout=0,
        )
    logger.info(f"Started {len(chunks)} chunks for {len(pending)} pending analyses")
    return len(chunks)


def chunk_run_name() -> str:
    first, *others = flow_run.parameters["analysis_accessions"]
    return f"Ingest the proteins of {first}" + (
        f" and {len(others)} more" if others else ""
    )


@flow(flow_run_name=chunk_run_name)
def ingest_assembly_proteins_chunk(
    analysis_accessions: list[str],
) -> list[IngestionResult]:
    """Ingests the proteins of each analysis. A failed analysis does not stop the others.

    :param analysis_accessions: The MGYAs of the chunk.
    :return: What happened to each analysis that did not fail.
    :raises IngestionFailed: At the end, when any analysis failed.
    """
    logger = get_run_logger()
    results, failed = [], []
    for accession in analysis_accessions:
        state = ingest_analysis_task(accession, return_state=True)
        if state.is_completed():
            results.append(state.result())
        else:
            logger.error(f"Protein ingestion of {accession} failed: {state.message}")
            failed.append(accession)
    if failed:
        raise IngestionFailed(
            f"Protein ingestion failed for {len(failed)} of {len(analysis_accessions)}"
            f" analyses: {', '.join(failed)}"
        )
    return results


@flow(flow_run_name="Ingest the proteins of {accession}")
def ingest_analysis_proteins(accession: str) -> list[IngestionResult]:
    """Ingests the proteins of one MGYA, or of every annotated analysis of one ERZ. For use by hand.

    :param accession: An MGYA or an ERZ accession.
    :return: What happened to each analysis.
    """
    return [
        ingest_analysis_task(analysis_accession)
        for analysis_accession in assembly_analyses.resolve_accession(accession)
    ]
