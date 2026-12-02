"""The protein dataset as a DuckLake: its catalogue, its tables and its publications.

The catalogue is a DuckDB file beside the data. DuckDB locks it, so either one process has it open
to write, or any number to read. Like parquet_files, this module does not import Django, so that
the release pipeline and the migration can read the lake the same way.
"""

import os
from datetime import date
from pathlib import Path
from typing import NamedTuple
from uuid import UUID

import duckdb

from proteins.dataset.parquet_files import SCHEMAS, SORT_ORDER, DatasetError

CATALOGUE = "catalog.ducklake"
BACKUPS = "backups"
KEPT_BACKUPS = 7
# MGnify v1's copy stays a file beside the lake: the metadata snapshot reads it, and no publication holds it.
TABLES = [table for table in SCHEMAS if table != "v1/analyses"]
CHECKSUM = "STRUCT(rows BIGINT, hi HUGEINT, lo HUGEINT)"


class LakeLocked(Exception):
    """Another process has the lake's catalogue open."""


class Publication(NamedTuple):
    """A row of lake.publication, with the snapshot that added it."""

    snapshot: int
    uuid: UUID
    day: date
    assembly_proteins_ids: list[int]
    checksums: dict[str, dict]

    @property
    def rows(self) -> dict[str, int]:
        """The number of rows that the publication added to each table."""
        return {table: c["rows"] for table, c in self.checksums.items()}


def table_name(table: str) -> str:
    """The lake's name for a table of parquet_files.SCHEMAS, such as lake.metadata.gene_callers.

    :param table: The table, such as "metadata/gene_callers".
    """
    return "lake." + table.replace("/", ".")


def _quote(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _schema_and_name(table: str) -> tuple[str, str]:
    """A table's schema and name in the lake, quoted, such as ('metadata', 'gene_callers').

    DuckLake's functions take them apart: its change feed macro finds only the tables of main.
    """
    schema, _, name = table.rpartition("/")
    return _quote(schema or "main"), _quote(name)


def _fsync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _attach(
    root: Path, read_only: bool, config: dict | None = None
) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(config=config or {})
    options = f"DATA_PATH {_quote(f'{root}/data/')}" + (
        ", READ_ONLY" if read_only else ""
    )
    try:
        con.execute(
            f"ATTACH {_quote(f'ducklake:{root / CATALOGUE}')} AS lake ({options})"
        )
    except duckdb.IOException as error:
        con.close()
        if "Could not set lock on file" in str(error):
            raise LakeLocked(f"Another process has {root / CATALOGUE} open") from error
        raise
    return con


def connect(
    root: Path, read_only: bool = False, config: dict | None = None
) -> duckdb.DuckDBPyConnection:
    """A connection with the lake attached as `lake`, kept for the whole of a run.

    :param root: The protein dataset's directory.
    :param read_only: Whether to only read, as the release's dump does.
    :param config: DuckDB's settings, such as its memory limit.
    :raises LakeLocked: If another process has the catalogue open, unless both only read.
    """
    if not (root / CATALOGUE).is_file():
        raise DatasetError(f"{root} has no lake")
    return _attach(root, read_only, config)


def create(root: Path) -> None:
    """Makes an empty lake, with every table and no publication.

    It is how each lake is made, so that all have the same tables and options: the tests' lakes, a dev
    instance's, and the production lake, made once by the migration from the current protein database.

    :param root: The protein dataset's directory, which must not have a lake yet.
    """
    if (root / CATALOGUE).exists():
        raise DatasetError(f"{root} already has a lake")
    root.mkdir(parents=True, exist_ok=True)
    (root / BACKUPS).mkdir(exist_ok=True)
    with _attach(root, read_only=False) as con:
        for option, value in (
            ("parquet_compression", "zstd"),
            ("parquet_compression_level", 1),
            # A heavy day writes two protein files, and a typical day one.
            ("target_file_size", "2GiB"),
            ("data_inlining_row_limit", 0),
        ):
            con.execute(f"CALL lake.set_option('{option}', '{value}')")
        for schema in sorted({table.split("/")[0] for table in TABLES if "/" in table}):
            con.execute(f"CREATE SCHEMA lake.{schema}")
        for table in TABLES:
            schema = SCHEMAS[table]
            types = con.from_arrow(schema.empty_table()).types
            columns = [
                f"{field.name} {type}{'' if field.nullable else ' NOT NULL'}"
                for field, type in zip(schema, types)
            ]
            order = SORT_ORDER[table]
            if table == "protein":
                # The hash's top 6 bits, which DuckLake skips files on, as it cannot on a BLOB.
                columns.append("prefix TINYINT NOT NULL")
                order = ["prefix", *order]
            con.execute(f"CREATE TABLE {table_name(table)} ({', '.join(columns)})")
            con.execute(
                f"ALTER TABLE {table_name(table)} SET SORTED BY ({', '.join(order)})"
            )
        # One row for each publication, inlined so that it stays in the catalogue and its backups.
        con.execute(f"""
            CREATE TABLE lake.publication (
                uuid UUID NOT NULL,
                day DATE NOT NULL,
                assembly_proteins_ids INTEGER[] NOT NULL,
                checksums MAP(VARCHAR, {CHECKSUM}) NOT NULL
            )
            """)
        con.execute(
            "CALL lake.set_option('data_inlining_row_limit', 10, table_name => 'publication')"
        )


def insert_publication(
    con: duckdb.DuckDBPyConnection,
    uuid: UUID,
    day: date,
    assembly_proteins_ids: list[int],
    checksums: dict[str, dict],
) -> None:
    """Adds a publication record, in the caller's transaction.

    The checksums go in as text, since DuckDB rounds a Python int beyond 64 bits in a map to a DOUBLE.

    :param con: A connection from connect().
    :param uuid: The UUID of the update's row in dataset_update.
    :param day: The update's day.
    :param assembly_proteins_ids: The records whose staged rows the publication holds.
    :param checksums: By table, the checksum() of the rows that the publication adds.
    """
    con.execute(
        f"INSERT INTO lake.publication VALUES (?, ?, ?, MAP(?::VARCHAR[], ?::{CHECKSUM}[]))",
        [
            str(uuid),
            day,
            assembly_proteins_ids,
            list(checksums),
            [{field: str(n) for field, n in c.items()} for c in checksums.values()],
        ],
    )


def publications(con: duckdb.DuckDBPyConnection) -> list[Publication]:
    """Every publication in the lake, oldest first.

    :param con: A connection from connect().
    """
    (end,) = con.execute("SELECT id FROM lake.current_snapshot()").fetchone()
    return [
        Publication(*row)
        for row in con.execute(
            "SELECT snapshot_id, uuid, day, assembly_proteins_ids, checksums"
            f" FROM lake.table_changes('publication', 0, {end}) ORDER BY snapshot_id"
        ).fetchall()
    ]


def latest_done(con: duckdb.DuckDBPyConnection, done: set[UUID]) -> int:
    """The snapshot of the newest publication that dataset_update records as done, which readers read.

    The latest snapshot will not do: it may be an attempt's that is not done yet. Only the tests call it
    in emgapi-v2: the protein release's dump reads the dataset at this snapshot.

    :param con: A connection from connect().
    :param done: The UUIDs of the done rows of dataset_update.
    """
    for publication in reversed(publications(con)):
        if publication.uuid in done:
            return publication.snapshot
    raise DatasetError("The protein dataset has no done publication")


def read_back(con: duckdb.DuckDBPyConnection, publication: Publication) -> None:
    """Checks that the rows a publication added can be read, and are the rows that were prepared.

    Each table's rows inserted at the publication's snapshot, read through DuckLake's change feed, must
    have the row count and checksum that its record holds, computed on the rows before they were inserted.
    So a missing or damaged file, and rows or columns that differ, stop the update before it is done.

    :param con: A connection from connect().
    :param publication: The publication.
    :raises DatasetError: If a file cannot be read, or a table's rows differ from the record.
    """
    at = publication.snapshot
    differ = []
    try:
        for table in TABLES:
            schema, name = _schema_and_name(table)
            inserted = (
                f"ducklake_table_insertions('lake', {schema}, {name}, {at}, {at})"
            )
            if checksum(con, table, inserted) != publication.checksums.get(table):
                differ.append(table)
    except duckdb.Error as error:
        raise DatasetError(
            f"The publication {publication.uuid} of {publication.day} could not be read back: {error}"
        ) from error
    if differ:
        raise DatasetError(
            f"The publication {publication.uuid} of {publication.day} does not match its record in {', '.join(differ)}"
        )


def sync_files(
    con: duckdb.DuckDBPyConnection, root: Path, publication: Publication
) -> None:
    """Syncs the files that a publication added, and their directories, since DuckLake does not sync them.

    :param con: A connection from connect().
    :param root: The protein dataset's directory.
    :param publication: The publication.
    """
    ((before,),) = con.execute(
        f"SELECT max(snapshot_id) FROM lake.snapshots() WHERE snapshot_id < {publication.snapshot}"
    ).fetchall()
    files = set()
    for table in TABLES:
        schema, name = _schema_and_name(table)
        listed = f"SELECT data_file FROM ducklake_list_files('lake', {name}, schema => {schema}"
        files.update(
            Path(path)
            for (path,) in con.execute(
                f"{listed}, snapshot_version => {publication.snapshot})"
                f" EXCEPT {listed}, snapshot_version => {before})"
            ).fetchall()
        )
    directories = {
        parent
        for file in files
        for parent in file.parents
        if parent.is_relative_to(root)
    }
    for path in sorted(files) + sorted(directories):
        _fsync(path)


def back_up(
    con: duckdb.DuckDBPyConnection, root: Path, publication: Publication
) -> None:
    """Copies the catalogue to a new file in backups/, while the caller holds it, as DuckLake documents.

    The copy is checkpointed, so that it stands alone with no WAL, then synced, renamed after the
    publication, and its directory synced, so that the backup is on disk before the publication is done.
    The temporary files of a backup that was killed before its rename are removed first.

    :param con: A connection from connect(), not read-only.
    :param root: The protein dataset's directory.
    :param publication: The latest publication.
    """
    backups = root / BACKUPS
    for left in backups.glob(".*"):
        left.unlink()
    name = f"{publication.day}-{publication.uuid}.ducklake"
    tmp = backups / f".{name}.tmp"
    con.execute(f"ATTACH {_quote(tmp)} AS backup")
    con.execute("COPY FROM DATABASE __ducklake_metadata_lake TO backup")
    con.execute("CHECKPOINT backup")
    con.execute("DETACH backup")
    _fsync(tmp)
    os.replace(tmp, backups / name)
    _fsync(backups)


def drop_old_backups(root: Path) -> None:
    """Deletes the backups beyond the latest KEPT_BACKUPS, once the latest backup's publication is done.

    :param root: The protein dataset's directory.
    """
    for old in sorted((root / BACKUPS).glob("*.ducklake"))[:-KEPT_BACKUPS]:
        old.unlink()


def checksum(con: duckdb.DuckDBPyConnection, table: str, source: str) -> dict:
    """The row count and checksum of the rows of `source`, over the columns of a lake table.

    Each row's columns, by name, are written as JSON, which quotes and escapes strings and writes NULL,
    and the rows' MD5s are summed, so the rows' order does not count but duplicates do.

    :param con: A connection from connect().
    :param table: The table of parquet_files.SCHEMAS whose columns to read, such as "protein".
    :param source: What to read them from, such as "lake.table_insertions('protein', 5, 5)".
    """
    columns = ", ".join(
        column
        for column, *_ in con.execute(f"FROM {table_name(table)} LIMIT 0").description
    )
    rows, hi, lo = con.execute(f"""
        SELECT
            count(*),
            coalesce(sum((m >> 64)::UBIGINT), 0),
            coalesce(sum((m & 18446744073709551615)::UBIGINT), 0)
        FROM (SELECT md5_number(to_json(r)) AS m FROM (SELECT {columns} FROM {source}) r)
        """).fetchone()
    return {"rows": rows, "hi": hi, "lo": lo}
