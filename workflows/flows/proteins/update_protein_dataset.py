import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import UUID

import duckdb
from prefect import get_run_logger
from prefect.cache_policies import NO_CACHE
from prefect.states import Completed

from activate_django_first import EMG_CONFIG

from proteins.dataset import lake
from proteins.dataset.export import daily_update
from workflows.prefect_utils.flows_utils import django_db_flow as flow
from workflows.prefect_utils.flows_utils import django_db_task as task


# The tasks that take the lake's connection do not cache, since Prefect cannot hash a connection.
@task(
    task_run_name="Check the protein dataset against dataset_update",
    cache_policy=NO_CACHE,
)
def resolve(con: duckdb.DuckDBPyConnection, root: Path) -> None:
    daily_update.resolve(con, root)


@task(task_run_name="Check if the dataset update of {day} is done")
def is_done(day: date) -> bool:
    return daily_update.is_done(day)


@task(task_run_name="Start the dataset update of {day}")
def start_update(day: date) -> tuple[int, UUID]:
    return daily_update.start_update(day)


@task(task_run_name="Read the staged rows")
def read_staged_rows(scratch: Path) -> daily_update.Staged:
    return daily_update.read_staged_rows(scratch)


@task(task_run_name="Publish the staged rows as {day}", cache_policy=NO_CACHE)
def publish(
    con: duckdb.DuckDBPyConnection,
    uuid: UUID,
    day: date,
    staged: daily_update.Staged,
    root: Path,
) -> lake.Publication:
    return daily_update.publish(con, uuid, day, staged, root)


@task(
    task_run_name="Read back, back up and finish dataset update {update_id}",
    cache_policy=NO_CACHE,
)
def finalise(
    con: duckdb.DuckDBPyConnection,
    root: Path,
    update_id: int,
    publication: lake.Publication,
) -> None:
    daily_update.finalise(con, root, update_id, publication)


@flow(
    flow_run_name="Update the protein dataset",
    retries=1,
    retry_delay_seconds=30 * 60,
)
def update_protein_dataset():
    """Moves the staged rows of the MGYP database into a new publication of the protein dataset.

    The flow holds the lake's catalogue from start to end, so no other process writes to the protein
    dataset meanwhile. A flow run that finds it held changes nothing, and ends as Skipped.

    A flow run that fails is retried once, 30 minutes later, from the start: its first step finishes or
    leaves staged what the failed attempt left.
    """
    logger = get_run_logger()
    root = Path(EMG_CONFIG.proteins.dataset_dir)
    day = datetime.now(timezone.utc).date()

    try:
        con = lake.connect(
            root,
            config={
                "memory_limit": EMG_CONFIG.proteins.duckdb_memory_limit,
                "temp_directory": f"{EMG_CONFIG.proteins.tmp_dir}/protein-dataset-sort",
            },
        )
    except lake.LakeLocked as e:
        logger.warning(str(e))
        return Completed(name="Skipped", message=str(e))
    with con:
        try:
            resolve(con, root)
        except Exception as e:
            daily_update.record_stop(day, e)
            raise
        if is_done(day):
            logger.info(f"The dataset update of {day} is done already")
            return

        update_id, uuid = start_update(day)
        try:
            with tempfile.TemporaryDirectory(
                prefix="protein-dataset-update-", dir=EMG_CONFIG.proteins.tmp_dir
            ) as scratch:
                staged = read_staged_rows(Path(scratch))
                publication = publish(con, uuid, day, staged, root)
                finalise(con, root, update_id, publication)
        except Exception as e:
            # Marks the row failed only if finish_update did not commit.
            daily_update.record_error(update_id, e, failed=True)
            raise
    logger.info(f"Updated the protein dataset with {day}: {publication.rows}")
