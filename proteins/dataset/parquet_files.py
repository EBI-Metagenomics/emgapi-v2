"""The protein dataset's tables: their schemas and sort orders, and the atomic write of a Parquet file.

The lake's tables are made from these schemas, and MGnify v1's copy is a Parquet file in its schema.
This module does not import Django, so that code outside emgapi-v2 (a protein release, the migration
from the current protein database) can use the same schemas.
"""

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HASH = pa.binary(32)


def _schema(*fields):
    return pa.schema(
        [pa.field(name, type, nullable=nullable) for name, type, nullable in fields]
    )


SCHEMAS = {
    "protein": _schema(
        ("id", pa.int64(), False),
        ("hash", HASH, False),
        ("sequence", pa.string(), False),
    ),
    # One gene of an assembly, however many of its analyses predicted it.
    "occurrence": _schema(
        ("id", pa.int64(), False),
        ("protein_id", pa.int64(), False),
        ("contig_id", pa.int64(), False),
        ("assembly_id", pa.int32(), False),
        ("start_position", pa.int32(), False),
        ("end_position", pa.int32(), False),
        ("strand", pa.int8(), False),
    ),
    # Each assembly proteins record that predicted an occurrence, with its call.
    "occurrence_analysis": _schema(
        ("occurrence_id", pa.int64(), False),
        ("assembly_proteins_id", pa.int32(), False),
        ("gene_caller_id", pa.int16(), False),
        ("truncation", pa.string(), True),
    ),
    "contig": _schema(
        ("id", pa.int64(), False),
        ("assembly_id", pa.int32(), False),
        ("name", pa.string(), False),
        ("original_name", pa.string(), True),
        ("length", pa.int32(), False),
        ("hash", HASH, False),
        ("kmer_coverage", pa.float64(), True),
    ),
    # What emgapi-v2 knows of each assembly proteins record, through its MGYA.
    "metadata/assembly_proteins": _schema(
        ("assembly_proteins_id", pa.int32(), False),
        ("assembly_id", pa.int32(), False),
        ("assembly_accession", pa.string(), False),
        ("source", pa.string(), False),  # assembly_analysis or gene_calling
        ("pipeline_version", pa.string(), False),
        ("analysis_accession", pa.string(), False),
        ("study_accession", pa.string(), False),
        # The study's ERP, as the release names it.
        ("ena_study_accession", pa.string(), True),
        ("biome_lineage", pa.string(), True),  # NULL when the sample has no biome
        ("is_private", pa.bool_(), False),
        ("is_suppressed", pa.bool_(), False),
    ),
    # Every assembly proteins record, withheld or not: what a rebuild restores.
    "metadata/assembly_proteins_registry": _schema(
        ("id", pa.int32(), False),
        ("assembly_id", pa.int32(), False),
        ("source", pa.string(), False),
        ("pipeline_version", pa.string(), False),
        ("analysis_accession", pa.string(), False),
    ),
    # Every assembly, as the registry above.
    "metadata/assemblies": _schema(
        ("id", pa.int32(), False),
        ("accession", pa.string(), False),
    ),
    "metadata/gene_callers": _schema(
        ("id", pa.int16(), False),
        ("name", pa.string(), False),
        ("version", pa.string(), False),
    ),
    # MGnify v1's 4.1 and 5.0 assembly analyses, written by the migration, for the snapshot of the
    # records whose MGYA emgapi-v2 does not have. Deleted once none is left.
    "v1/analyses": _schema(
        ("assembly_accession", pa.string(), False),
        ("pipeline_version", pa.string(), False),
        ("analysis_accession", pa.string(), False),
        ("study_accession", pa.string(), False),
        ("ena_study_accession", pa.string(), True),
        ("biome_lineage", pa.string(), True),
        ("is_private", pa.bool_(), False),
        ("is_suppressed", pa.bool_(), False),
    ),
}
V1_ANALYSES = "v1/analyses.parquet"

SORT_ORDER = {
    "protein": ["hash"],
    "occurrence": ["assembly_id", "contig_id", "start_position"],
    "occurrence_analysis": ["assembly_proteins_id", "occurrence_id"],
    "contig": ["assembly_id", "id"],
    "metadata/assembly_proteins": ["assembly_proteins_id"],
    "metadata/assembly_proteins_registry": ["id"],
    "metadata/assemblies": ["id"],
    "metadata/gene_callers": ["id"],
    "v1/analyses": ["analysis_accession"],
}

ROW_GROUP_SIZE = 122_880


class DatasetError(Exception):
    """The protein dataset is missing or cannot be read."""


def write(path: Path, table: str, data: pa.Table) -> None:
    """Writes `data` to `path` in the table's schema and sort order, all or nothing.

    :param path: The file to write.
    :param table: The table whose schema and sort order the file has.
    :param data: The rows.
    """
    schema = SCHEMAS[table]
    data = (
        data.select(schema.names)
        .cast(schema)
        .sort_by([(column, "ascending") for column in SORT_ORDER[table]])
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    with open(tmp, "wb") as f:
        pq.write_table(
            data,
            f,
            row_group_size=ROW_GROUP_SIZE,
            compression="zstd",
            compression_level=1,
            write_statistics=True,
        )
        f.flush()
        os.fsync(f.fileno())
    tmp.rename(path)
