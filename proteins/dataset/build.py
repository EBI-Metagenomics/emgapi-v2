"""Building the MGYP database from the protein dataset: once after the migration, and to recover a lost MGYP database."""

import logging
from datetime import date
from pathlib import Path
from time import monotonic

import numpy as np
import psycopg
import pyarrow as pa
from django.apps import apps

from proteins.dataset import lake
from proteins.models import DatasetOwner

logger = logging.getLogger(__name__)

# In the order of their foreign keys.
REGISTRIES = {
    "assembly": ("metadata/assemblies", {"id": "id", "accession": "accession"}),
    "assembly_proteins": (
        "metadata/assembly_proteins_registry",
        {
            "id": "id",
            "assembly_id": "assembly_id",
            "source": "source",
            "pipeline_version": "pipeline_version",
            "analysis_accession": "analysis_accession",
        },
    ),
    "gene_caller": (
        "metadata/gene_callers",
        {"id": "id", "name": "name", "version": "version"},
    ),
}
SEQUENCES = {
    "protein": "protein_id_seq",
    "contig": "contig_id_seq",
    "occurrence": "occurrence_id_seq",
}
# MGYPs that a lost MGYP database gave are in no publication, but could have been seen. By default a rebuild
# skips this many ids past the protein dataset's highest: about 6 days at the heaviest projected rate.
LOST_MGYP_MARGIN = 10**8
# PostgreSQL's binary COPY format, big-endian: a row is its field count, then each field's length and value.
COPY_HEADER = b"PGCOPY\n\xff\r\n\x00" + bytes(8)
COPY_TRAILER = b"\xff\xff"
COPY_ROW = np.dtype(
    [
        ("fields", ">i2"),
        ("hash_length", ">i4"),
        ("hash", "S32"),
        ("id_length", ">i4"),
        ("id", ">i8"),
    ]
)


class BuildError(Exception):
    """The MGYP database or the protein dataset does not allow the build."""


def build_mgyp_database(
    dsn: str, root: Path, rebuild: bool = False, protein_id_start: int | None = None
) -> date:
    """Fills the MGYP database, the Postgres schema that accessioning looks hashes up in, from the protein dataset.

    The protein dataset, the lake, holds every protein, contig and occurrence; the MGYP database
    holds only what accessioning needs: the hash -> MGYP map, the registries and the staged rows. The
    migration writes the protein dataset only, so this runs once after it, and again only to recover a lost
    MGYP database (`rebuild`). It is not part of the daily runs.

    It loads the latest publication into a schema just created by mgyp_schema.sql, and holds the lake
    throughout, so that no update writes it meanwhile. Without `rebuild`, the protein dataset must hold
    the migration's publication only. Returns the day of the publication built from.

    :param dsn: libpq connection string of the MGYP database, as proteindb_owner.
    :param root: The protein dataset's directory.
    :param rebuild: To recover a lost MGYP database.
    :param protein_id_start: The first protein id to allocate. By default, the protein dataset's
        highest + 1, or for a rebuild + LOST_MGYP_MARGIN.
    :raises lake.LakeLocked: If an update has the lake open.
    """
    with lake.connect(root, read_only=True) as con:
        publications = con.execute(
            "SELECT uuid, day FROM lake.publication ORDER BY day"
        ).fetchall()
        if not publications:
            raise BuildError("The protein dataset has no publication")
        if not rebuild and len(publications) > 1:
            raise BuildError(
                f"The protein dataset has {len(publications)} publications, so this is a rebuild, which needs --rebuild"
            )
        day = publications[-1][1]
        at = f"AT (VERSION => {lake.latest_done(con, {uuid for uuid, _ in publications})})"
        top = {
            table: con.execute(
                f"SELECT coalesce(max(id), 0) FROM {lake.table_name(table)} {at}"
            ).fetchone()[0]
            for table in SEQUENCES
        }
        if protein_id_start is None:
            protein_id_start = top["protein"] + (LOST_MGYP_MARGIN if rebuild else 1)
        elif protein_id_start <= top["protein"]:
            raise BuildError(
                f"--protein-id-start {protein_id_start} is not above the protein dataset's highest protein id, {top['protein']}"
            )
        logger.info(f"protein ids start at {protein_id_start}")

        with psycopg.connect(dsn, autocommit=True) as conn:
            check_empty(conn)
            # Before the hours of the partitions, so that their unique constraints fail early.
            with conn.transaction():
                for name, (table, columns) in REGISTRIES.items():
                    rows = con.execute(
                        f"SELECT {', '.join(columns.values())} FROM {lake.table_name(table)} {at}"
                    ).fetchall()
                    with conn.cursor().copy(
                        f"COPY {name} ({', '.join(columns)}) FROM STDIN"
                    ) as copy:
                        for row in rows:
                            copy.write_row(row)
            for p in range(64):
                build_partition(
                    conn,
                    p,
                    con.sql(
                        f"SELECT hash, id FROM lake.protein {at} WHERE prefix = {p}"
                    ).to_arrow_reader(),
                )
            for name in REGISTRIES:
                (start,) = conn.execute(
                    f"SELECT coalesce(max(id), 0) + 1 FROM {name}"
                ).fetchone()
                conn.execute(f"ALTER TABLE {name} ALTER COLUMN id RESTART WITH {start}")
            for table, sequence in SEQUENCES.items():
                start = protein_id_start if table == "protein" else top[table] + 1
                conn.execute("SELECT setval(%s, %s, false)", [sequence, start])

            logger.info("vacuuming protein")
            conn.execute("VACUUM (ANALYZE) protein")
            # The dataset update stops on a publication that dataset_update lacks.
            conn.cursor().executemany(
                "INSERT INTO dataset_update (uuid, day, status, finished_at, message)"
                " VALUES (%s, %s, 'done', now(), 'built from the protein dataset')",
                publications,
            )
    return day


def tables() -> list[str]:
    """Every table of the MGYP database but dataset_owner, which always has its one row."""
    return [
        model._meta.db_table
        for model in apps.get_app_config("proteins").get_models()
        if model is not DatasetOwner
    ]


def check_empty(conn: psycopg.Connection) -> None:
    """An interrupted build is not resumed, so it must start from the schema mgyp_schema.sql creates.

    :param conn: A connection to the MGYP database, as proteindb_owner.
    """
    try:
        (partitions,) = conn.execute(
            "SELECT count(*) FROM pg_inherits WHERE inhparent = 'protein'::regclass"
        ).fetchone()
    except psycopg.errors.UndefinedTable:
        raise BuildError(
            "No protein table on the search_path: add options='-c search_path=<schema>' to the DSN"
        )
    if partitions != 64:
        raise BuildError(
            f"protein has {partitions} partitions: drop the schema and apply mgyp_schema.sql again"
        )
    filled = [
        table
        for table in tables()
        if conn.execute(f"SELECT EXISTS (SELECT FROM {table})").fetchone()[0]
    ]
    if filled:
        raise BuildError(
            f"{', '.join(filled)} not empty: drop the schema and apply mgyp_schema.sql again"
        )


def copy_rows(batch: pa.RecordBatch) -> bytes:
    """A batch of (hash, id) in the binary COPY format. Every row has the same width, so numpy lays them out.

    :param batch: Rows with a 32-byte hash and an id, neither NULL.
    """
    # The lake gives hashes as variable-length binary, which numpy cannot lay out.
    hashes = batch.column("hash").cast(pa.binary(32))
    rows = np.empty(len(batch), COPY_ROW)
    rows["fields"], rows["hash_length"], rows["id_length"] = 2, 32, 8
    rows["hash"] = np.frombuffer(
        hashes.buffers()[1], "S32", len(batch), hashes.offset * 32
    )
    rows["id"] = batch.column("id").to_numpy()
    return rows.tobytes()


def build_partition(
    conn: psycopg.Connection, p: int, batches: pa.RecordBatchReader
) -> None:
    """Replaces an empty partition with one loaded before its index is built, which is faster.

    :param conn: A connection to the MGYP database, as proteindb_owner.
    :param p: The partition, 0 to 63.
    :param batches: The prefix's (hash, id) rows.
    """
    started = monotonic()
    name = f"protein_{p:02x}"
    low = "MINVALUE" if p == 0 else f"'\\x{4 * p:02x}'::bytea"
    high = "MAXVALUE" if p == 63 else f"'\\x{4 * (p + 1):02x}'::bytea"
    in_range = " AND ".join(
        [
            *([f"hash >= {low}"] if p > 0 else []),
            *([f"hash < {high}"] if p < 63 else []),
        ]
    )
    conn.execute(f"DROP TABLE {name}")
    # The partition's CHECK constraints are required to attach it, and the range one spares ATTACH its scan.
    # LIKE does not copy storage parameters, so mgyp_schema.sql's are repeated: vacuum after every 100,000
    # inserts, so that lookups of new proteins become index-only. The threshold is fixed, since a proportional
    # one would vacuum less and less often as the partition grows.
    conn.execute(
        f"""CREATE TABLE {name} (LIKE protein INCLUDING CONSTRAINTS,
                CONSTRAINT {name}_range CHECK ({in_range}))
            WITH (autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 100000)"""
    )
    rows = 0
    with conn.cursor().copy(
        f"COPY {name} (hash, id) FROM STDIN (FORMAT BINARY)"
    ) as copy:
        copy.write(COPY_HEADER)
        for batch in batches:
            copy.write(copy_rows(batch))
            rows += len(batch)
        copy.write(COPY_TRAILER)
    conn.execute(f"ALTER TABLE {name} ADD PRIMARY KEY (hash) INCLUDE (id)")
    conn.execute(
        f"ALTER TABLE protein ATTACH PARTITION {name} FOR VALUES FROM ({low}) TO ({high})"
    )
    conn.execute(f"ALTER TABLE {name} DROP CONSTRAINT {name}_range")
    conn.execute(f"GRANT SELECT ON {name} TO proteindb_accession, proteindb_read")
    logger.info("%s: %d rows in %.0f s", name, rows, monotonic() - started)
