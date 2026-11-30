"""The dataset update: moves the staged rows of the MGYP database into a new publication of the protein dataset.

Each function is one step, which the update_protein_dataset flow runs as a task.
"""

import logging
from datetime import date
from itertools import batched
from pathlib import Path
from typing import Iterable, NamedTuple
from uuid import UUID

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from django.db import connections, transaction
from django.utils import timezone

from proteins.dataset import lake, parquet_files
from proteins.dataset.export import metadata_snapshot
from proteins.models import (
    Assembly,
    AssemblyProteins,
    DatasetUpdate,
    GeneCaller,
    StagedContig,
    StagedOccurrence,
    StagedProtein,
)
from proteins.routers import MGYP

logger = logging.getLogger(__name__)

# The staged tables, with the columns read from each.
STAGED_SCHEMAS = {
    "protein": parquet_files.SCHEMAS["protein"],
    "contig": pa.schema(
        [
            ("id", pa.int64()),
            ("assembly_proteins_id", pa.int32()),
            ("name", pa.string()),
            ("original_name", pa.string()),
            ("length", pa.int32()),
            ("hash", parquet_files.HASH),
            ("kmer_coverage", pa.float64()),
        ]
    ),
    "occurrence": pa.schema(
        [
            ("id", pa.int64()),
            ("protein_id", pa.int64()),
            ("contig_id", pa.int64()),
            ("assembly_proteins_id", pa.int32()),
            ("gene_caller_id", pa.int16()),
            ("start_position", pa.int32()),
            ("end_position", pa.int32()),
            ("strand", pa.int8()),
            ("truncation", pa.string()),
        ]
    ),
}
STAGED_MODELS = {
    "protein": StagedProtein,
    "contig": StagedContig,
    "occurrence": StagedOccurrence,
}
# The assemblies of the records in A that have a record outside A, whose rows are in the protein dataset.
HELD = (
    "CREATE TEMP TABLE held AS SELECT r.assembly_id FROM registry r"
    " LEFT JOIN loading l ON l.id = r.id"
    " GROUP BY r.assembly_id HAVING count(l.id) BETWEEN 1 AND count(*) - 1"
)
# The lowest id of each contig hash, and of each occurrence's contig, start, end, strand and
# protein, in the held assemblies' rows. An occurrence's contig is the lowest id of its hash, since
# a migrated occurrence may be on a higher-id copy of its contig. The join to existing_contig keeps
# only the held assemblies' contigs anyway, but filtering them by assembly lets the read skip the
# other assemblies' row groups.
EXISTING = {
    "contig": "SELECT assembly_id, hash, min(id) AS id FROM lake_contig"
    " WHERE assembly_id IN (SELECT assembly_id FROM held) GROUP BY ALL",
    "occurrence": "SELECT e.id AS contig_id, o.start_position, o.end_position, o.strand,"
    " o.protein_id, min(o.id) AS id FROM lake_occurrence o"
    " JOIN lake_contig c ON c.id = o.contig_id"
    " JOIN existing_contig e ON e.assembly_id = c.assembly_id AND e.hash = c.hash"
    " WHERE o.assembly_id IN (SELECT assembly_id FROM held)"
    " AND c.assembly_id IN (SELECT assembly_id FROM held) GROUP BY ALL",
}
# The id each staged contig and occurrence takes: the lowest existing one of its assembly that it
# matches, or else the lowest staged one.
MATCH = (
    "CREATE TEMP TABLE contig_ids AS SELECT c.id AS staged_id,"
    " coalesce(e.id, min(c.id) OVER (PARTITION BY r.assembly_id, c.hash)) AS id"
    " FROM staged_contig c JOIN registry r ON r.id = c.assembly_proteins_id"
    " LEFT JOIN existing_contig e ON e.assembly_id = r.assembly_id AND e.hash = c.hash",
    "CREATE TEMP TABLE occurrence_ids AS SELECT o.id AS staged_id, m.id AS contig_id,"
    " coalesce(e.id, min(o.id) OVER ("
    "PARTITION BY m.id, o.start_position, o.end_position, o.strand, o.protein_id)) AS id"
    " FROM staged_occurrence o JOIN contig_ids m ON m.staged_id = o.contig_id"
    " LEFT JOIN existing_occurrence e ON e.contig_id = m.id"
    " AND e.start_position = o.start_position AND e.end_position = o.end_position"
    " AND e.strand = o.strand AND e.protein_id = o.protein_id",
)
# The rows that the publication adds: the proteins, with the hash's top 6 bits, and the matched rows whose
# id is their own, and the links.
NEW_ROWS = {
    "protein": "SELECT *, (('0x' || left(hex(hash), 2))::INTEGER >> 2)::TINYINT AS prefix"
    " FROM staged_protein",
    "contig": "SELECT c.id, r.assembly_id, c.name, c.original_name, c.length, c.hash,"
    " c.kmer_coverage FROM staged_contig c"
    " JOIN registry r ON r.id = c.assembly_proteins_id"
    " JOIN contig_ids m ON m.staged_id = c.id WHERE m.id = c.id",
    "occurrence": "SELECT o.id, o.protein_id, m.contig_id, r.assembly_id, o.start_position,"
    " o.end_position, o.strand FROM staged_occurrence o"
    " JOIN registry r ON r.id = o.assembly_proteins_id"
    " JOIN occurrence_ids m ON m.staged_id = o.id WHERE m.id = o.id",
    "occurrence_analysis": "SELECT DISTINCT m.id AS occurrence_id, o.assembly_proteins_id,"
    " o.gene_caller_id, o.truncation"
    " FROM staged_occurrence o JOIN occurrence_ids m ON m.staged_id = o.id",
}
# The rows that a server-side cursor sends at a time.
BATCH_ROWS = 100_000


class DatasetUpdateError(Exception):
    """The dataset_update table does not allow the update to go on."""


class Staged(NamedTuple):
    """The staged rows that this update moves into the protein dataset, as read from the MGYP database.

    Accessioning writes an analysis's new proteins, contigs and occurrences to the staged tables in the
    transaction that allocates their MGYPs. They stay there, accessioned but not yet in the protein dataset,
    until the dataset update publishes them in the protein dataset and deletes them.
    """

    assembly_proteins_ids: list[int]
    files: dict[str, Path]  # each staged table's rows, in the scratch directory
    assembly_proteins: pa.Table  # the registries, read in the same snapshot as the rows
    assemblies: pa.Table
    gene_callers: pa.Table


def resolve(con: duckdb.DuckDBPyConnection, root: Path) -> None:
    """Checks that the lake holds every done update, and finishes an update that published but did not finish.

    Publications and updates are matched by UUID, since a restored MGYP database can issue an update's id again.

    :param con: The lake, from lake.connect().
    :param root: The protein dataset's directory.
    :raises DatasetUpdateError: If the lake lacks a done update, or has a publication that dataset_update lacks.
    :raises DatasetError: If the publication of an update to finish fails its read-back.
    """
    published = {
        publication.uuid: publication for publication in lake.publications(con)
    }
    updates = {
        uuid: (id, day, status)
        for uuid, id, day, status in DatasetUpdate.objects.values_list(
            "uuid", "id", "day", "status"
        )
    }
    if lost := sorted(
        day
        for uuid, (_, day, status) in updates.items()
        if status == DatasetUpdate.Status.DONE and uuid not in published
    ):
        raise DatasetUpdateError(
            f"The protein dataset lacks the done updates of {', '.join(map(str, lost))}, whose staged rows are deleted"
        )
    if unknown := published.keys() - updates.keys():
        raise DatasetUpdateError(
            f"The protein dataset has publications that are not in dataset_update: {', '.join(map(str, sorted(unknown)))}."
            " The protein dataset is ahead of the MGYP database, so updating again would duplicate their rows"
        )
    for uuid, publication in published.items():
        id, day, status = updates[uuid]
        if status != DatasetUpdate.Status.DONE:
            logger.warning(
                "finishing the update of %s, published by an update that ended before",
                day,
            )
            finalise(con, root, id, publication)


def is_done(day: date) -> bool:
    """Whether a dataset update of this day is done.

    :param day: The day.
    """
    return DatasetUpdate.objects.filter(
        day=day, status=DatasetUpdate.Status.DONE
    ).exists()


def start_update(day: date) -> tuple[int, UUID]:
    """Records the start of an update. A running update holds the lake, so any other running update has ended.

    :param day: The day of the update.
    :return: The id and the UUID of the DatasetUpdate row.
    """
    with transaction.atomic(using=MGYP):
        DatasetUpdate.objects.filter(status=DatasetUpdate.Status.RUNNING).update(
            status=DatasetUpdate.Status.FAILED,
            finished_at=timezone.now(),
            message="ended without recording it",
        )
        update = DatasetUpdate.objects.create(
            day=day, status=DatasetUpdate.Status.RUNNING, started_at=timezone.now()
        )
        return update.id, update.uuid


def read_staged_rows(scratch: Path) -> Staged:
    """Reads the staged rows and the registries in one snapshot, so that the registries hold no record without its rows.

    A server-side cursor streams the rows to Parquet in batches, so a backlog does not have to fit in memory.

    :param scratch: A local directory for the Parquet files of the staged rows.
    """
    with transaction.atomic(using=MGYP):
        with connections[MGYP].cursor() as cursor:
            # Raw SQL: Django has no API for the isolation of one transaction. It must be the first
            # statement of the transaction, so that every read below sees one snapshot.
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        assembly_proteins_ids = choose_assembly_proteins()
        assembly_proteins = to_table(
            AssemblyProteins.objects.values_list(
                "id", "assembly_id", "source", "pipeline_version", "analysis_accession"
            ),
            parquet_files.SCHEMAS["metadata/assembly_proteins_registry"],
        )
        assemblies = to_table(
            Assembly.objects.values_list("id", "accession"),
            parquet_files.SCHEMAS["metadata/assemblies"],
        )
        gene_callers = to_table(
            GeneCaller.objects.values_list("id", "name", "version"),
            parquet_files.SCHEMAS["metadata/gene_callers"],
        )
        files = {}
        for table, schema in STAGED_SCHEMAS.items():
            files[table] = scratch / f"{table}.parquet"
            # iterator() reads with a server-side cursor, BATCH_ROWS rows at a time.
            rows = (
                STAGED_MODELS[table]
                .objects.filter(assembly_proteins_id__in=assembly_proteins_ids)
                .values_list(*schema.names)
                .iterator(chunk_size=BATCH_ROWS)
            )
            with pq.ParquetWriter(files[table], schema) as writer:
                for batch in batched(rows, BATCH_ROWS):
                    writer.write_table(to_table(batch, schema))
    return Staged(
        assembly_proteins_ids, files, assembly_proteins, assemblies, gene_callers
    )


def to_table(rows: Iterable[tuple], schema: pa.Schema) -> pa.Table:
    """Rows as an Arrow table.

    :param rows: Tuples in the column order of the schema.
    :param schema: The schema of the table.
    """
    columns = list(zip(*rows)) or [[] for _ in schema]
    return pa.Table.from_arrays(
        [pa.array(column, type=field.type) for column, field in zip(columns, schema)],
        schema=schema,
    )


def choose_assembly_proteins() -> list[int]:
    """The assembly proteins records with staged rows. Each record's rows are committed together and never staged again, so they are complete.

    Run it in the snapshot of read_staged_rows().
    """
    ids = StagedProtein.objects.values_list("assembly_proteins_id").union(
        StagedContig.objects.values_list("assembly_proteins_id"),
        StagedOccurrence.objects.values_list("assembly_proteins_id"),
    )
    return sorted(id for (id,) in ids)


def publish(
    con: duckdb.DuckDBPyConnection, uuid: UUID, day: date, staged: Staged, root: Path
) -> lake.Publication:
    """Matches the staged contigs and occurrences per assembly, and commits the rows, the metadata snapshot and the publication record.

    Within an assembly, contigs with one hash are one contig, and occurrences with one contig, start,
    end, strand and protein are one occurrence, with a link to each record that predicted it.

    :param con: The lake, from lake.connect(), whose latest snapshot is a done publication.
    :param uuid: The UUID of the update's row.
    :param day: The day.
    :param staged: What read_staged_rows() read.
    :param root: The protein dataset's directory, which holds MGnify v1's copy.
    :return: The publication.
    """
    new = {table: "new_" + table.replace("/", "_") for table in lake.TABLES}
    for table, data in (
        (
            "metadata/assembly_proteins",
            metadata_snapshot.build_snapshot(
                staged.assembly_proteins, staged.assemblies, root
            ),
        ),
        ("metadata/assembly_proteins_registry", staged.assembly_proteins),
        ("metadata/assemblies", staged.assemblies),
        ("metadata/gene_callers", staged.gene_callers),
    ):
        con.register(new[table], data)
    con.register("registry", staged.assembly_proteins)
    con.register(
        "loading", pa.table({"id": pa.array(staged.assembly_proteins_ids, pa.int32())})
    )
    for table in STAGED_SCHEMAS:
        con.read_parquet(str(staged.files[table])).create_view(f"staged_{table}")
    con.execute(HELD)
    (held,) = con.execute("SELECT count(*) FROM held").fetchone()
    for table, sql in EXISTING.items():
        # The lake's rows only if an assembly is held, as reading them scans the table.
        rows = lake.table_name(table) + ("" if held else " LIMIT 0")
        con.execute(f"CREATE TEMP VIEW lake_{table} AS FROM {rows}")
        con.execute(f"CREATE TEMP TABLE existing_{table} AS {sql}")
    for sql in MATCH:
        con.execute(sql)
    for table, sql in NEW_ROWS.items():
        con.execute(f"CREATE TEMP VIEW {new[table]} AS {sql}")
    checksums = {table: lake.checksum(con, table, new[table]) for table in lake.TABLES}

    # DuckLake writes each table's files in its sort order.
    con.execute("BEGIN")
    for table in lake.TABLES:
        if table.startswith("metadata/"):
            con.execute(f"DELETE FROM {lake.table_name(table)}")
        con.execute(
            f"INSERT INTO {lake.table_name(table)} BY NAME SELECT * FROM {new[table]}"
        )
    lake.insert_publication(con, uuid, day, staged.assembly_proteins_ids, checksums)
    con.execute("COMMIT")
    (publication,) = [p for p in lake.publications(con) if p.uuid == uuid]
    return publication


def finalise(
    con: duckdb.DuckDBPyConnection,
    root: Path,
    update_id: int,
    publication: lake.Publication,
) -> None:
    """Checks a publication and backs up the catalogue, then finishes its update and deletes the oldest backups.

    So an update is done only once readers can read its publication, its files are on disk, and the
    latest backup of the catalogue holds it.

    :param con: The lake, from lake.connect().
    :param root: The protein dataset's directory.
    :param update_id: The id of the DatasetUpdate row.
    :param publication: The update's publication, the latest in the lake.
    """
    lake.read_back(con, publication)
    lake.sync_files(con, root, publication)
    lake.back_up(con, root, publication)
    finish_update(update_id, publication)
    lake.drop_old_backups(root)


def finish_update(update_id: int, publication: lake.Publication) -> None:
    """Deletes the staged rows that a publication holds, and marks its update done. From here on, these rows exist only in the protein dataset.

    The update may be marked failed: a commit that reported an error may have committed.

    :param update_id: The id of the DatasetUpdate row.
    :param publication: The update's publication.
    """
    with transaction.atomic(using=MGYP):
        # Occurrences first, for their foreign key to the contigs.
        for model in (StagedOccurrence, StagedContig, StagedProtein):
            model.objects.filter(
                assembly_proteins_id__in=publication.assembly_proteins_ids
            ).delete()
        DatasetUpdate.objects.filter(id=update_id).update(
            status=DatasetUpdate.Status.DONE,
            finished_at=timezone.now(),
            assembly_proteins=len(publication.assembly_proteins_ids),
            proteins=publication.rows["protein"],
            contigs=publication.rows["contig"],
            occurrences=publication.rows["occurrence"],
        )


def record_stop(day: date, error: Exception) -> None:
    """Records an update that its first step stopped, as a failed update, so that the status report lists it.

    :param day: The day of the update.
    :param error: The error.
    """
    now = timezone.now()
    try:
        DatasetUpdate.objects.create(
            day=day,
            status=DatasetUpdate.Status.FAILED,
            started_at=now,
            finished_at=now,
            message=f"{type(error).__name__}: {error}",
        )
    except Exception:
        logger.exception("could not record the stop of the dataset update of %s", day)


def record_error(update_id: int, error: Exception, failed: bool) -> None:
    """Records an error on the update's row, as far as it still can.

    Only an update that is not done is marked failed: the condition on status keeps a done update done.

    :param update_id: The id of the DatasetUpdate row.
    :param error: The error.
    :param failed: Whether to mark the update failed. False for an error after the commit.
    """
    message = f"{type(error).__name__}: {error}"
    try:
        rows = DatasetUpdate.objects.filter(id=update_id)
        if failed:
            rows.filter(status=DatasetUpdate.Status.RUNNING).update(
                status=DatasetUpdate.Status.FAILED,
                finished_at=timezone.now(),
                message=message,
            )
        else:
            rows.update(message=message)
    except Exception:
        logger.exception("could not record the error on dataset update %s", update_id)
