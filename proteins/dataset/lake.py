"""The protein dataset as a DuckLake: its catalogue, its tables and its publications.

The catalogue is a DuckDB file beside the data. DuckDB locks it, so either one process has it open
to write, or any number to read. Like parquet_files, this module does not import Django, so that
the release pipeline and the migration can read the lake the same way.
"""

from pathlib import Path
from uuid import UUID

import duckdb

from proteins.dataset.parquet_files import SCHEMAS, SORT_ORDER, DatasetError

CATALOGUE = "catalog.ducklake"


class LakeLocked(Exception):
    """Another process has the lake's catalogue open."""


def table_name(table: str) -> str:
    """The lake's name for a table of parquet_files.SCHEMAS, such as lake.metadata.gene_callers.

    :param table: The table, such as "metadata/gene_callers".
    """
    return "lake." + table.replace("/", ".")


def _quote(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _attach(root: Path, read_only: bool) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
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


def connect(root: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """A connection with the lake attached as `lake`, kept for the whole of a run.

    :param root: The protein dataset's directory.
    :param read_only: Whether to only read, as the release's dump does.
    :raises LakeLocked: If another process has the catalogue open, unless both only read.
    """
    if not (root / CATALOGUE).is_file():
        raise DatasetError(f"{root} has no lake")
    return _attach(root, read_only)


def create(root: Path) -> None:
    """Makes an empty lake, with every table and no publication.

    :param root: The protein dataset's directory, which must not have a lake yet.
    """
    if (root / CATALOGUE).exists():
        raise DatasetError(f"{root} already has a lake")
    root.mkdir(parents=True, exist_ok=True)
    with _attach(root, read_only=False) as con:
        for option, value in (
            ("parquet_compression", "zstd"),
            ("parquet_compression_level", 1),
            # A heavy day writes two protein files, and a typical day one.
            ("target_file_size", "2GiB"),
            ("data_inlining_row_limit", 0),
        ):
            con.execute(f"CALL lake.set_option('{option}', '{value}')")
        for schema in sorted(
            {table.split("/")[0] for table in SCHEMAS if "/" in table}
        ):
            con.execute(f"CREATE SCHEMA lake.{schema}")
        for table, schema in SCHEMAS.items():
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
        con.execute("""
            CREATE TABLE lake.publication (
                uuid UUID NOT NULL,
                day DATE NOT NULL,
                assembly_proteins_ids INTEGER[] NOT NULL,
                checksums MAP(VARCHAR, STRUCT(rows BIGINT, hi HUGEINT, lo HUGEINT)) NOT NULL
            )
            """)
        con.execute(
            "CALL lake.set_option('data_inlining_row_limit', 10, table_name => 'publication')"
        )


def latest_done(con: duckdb.DuckDBPyConnection, done: set[UUID]) -> int:
    """The snapshot of the newest publication that dataset_update records as done, which readers read.

    The latest snapshot will not do: it may be an attempt's that is not done yet.

    :param con: A connection from connect().
    :param done: The UUIDs of the done rows of dataset_update.
    """
    (end,) = con.execute("SELECT id FROM lake.current_snapshot()").fetchone()
    for snapshot, uuid in con.execute(
        f"SELECT snapshot_id, uuid FROM lake.table_changes('publication', 0, {end})"
        " ORDER BY snapshot_id DESC"
    ).fetchall():
        if uuid in done:
            return snapshot
    raise DatasetError("The protein dataset has no done publication")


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
