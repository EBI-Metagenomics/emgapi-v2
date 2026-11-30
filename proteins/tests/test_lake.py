import subprocess
import sys
from datetime import date
from pathlib import Path
from uuid import uuid4

import pytest

from proteins.dataset import lake
from proteins.dataset.parquet_files import SCHEMAS, DatasetError

DAY1, DAY2 = date(2026, 9, 1), date(2026, 9, 2)
REPOSITORY = Path(__file__).parents[2]
ROWS = "(2, 7, 'c2', NULL, 90, '\\x00\\xff'::BLOB, NULL), (1, 7, 'c1', 'NODE_1', 120, '\\x01'::BLOB, 3.5)"
CONTIGS = f"(SELECT * FROM (VALUES {ROWS}) v(id, assembly_id, name, original_name, length, hash, kmer_coverage))"


def publish(con, day, **rows):
    """Inserts rows, given as SQL VALUES by table, and a publication record, in one commit."""
    uuid = uuid4()
    con.execute("BEGIN")
    for table, values in rows.items():
        con.execute(f"INSERT INTO {lake.table_name(table)} VALUES {values}")
    con.execute(
        "INSERT INTO lake.publication VALUES (?, ?, [], MAP {})", [str(uuid), day]
    )
    con.execute("COMMIT")
    (snapshot,) = con.execute("SELECT id FROM lake.current_snapshot()").fetchone()
    return uuid, snapshot


def count(con, table, snapshot):
    return con.execute(
        f"SELECT count(*) FROM {lake.table_name(table)} AT (VERSION => {snapshot})"
    ).fetchone()[0]


def test_create_makes_an_empty_lake_with_every_table(tmp_path):
    with pytest.raises(DatasetError, match="has no lake"):
        lake.connect(tmp_path)
    lake.create(tmp_path)
    with pytest.raises(DatasetError, match="already has a lake"):
        lake.create(tmp_path)

    with lake.connect(tmp_path, read_only=True) as con:
        for table in [*SCHEMAS, "publication"]:
            assert con.execute(
                f"SELECT count(*) FROM {lake.table_name(table)}"
            ).fetchone() == (0,)
        with pytest.raises(DatasetError, match="no done publication"):
            lake.latest_done(con, set())


def test_a_publication_of_metadata_only_is_read_at_its_snapshot(tmp_path):
    lake.create(tmp_path)
    with lake.connect(tmp_path) as con:
        uuid, snapshot = publish(
            con,
            DAY1,
            **{
                "metadata/assemblies": "(7, 'ERZ1')",
                "metadata/gene_callers": "(1, 'Prodigal', '2.6.3')",
            },
        )
        assert lake.latest_done(con, {uuid}) == snapshot
        assert count(con, "metadata/gene_callers", snapshot) == 1
        assert count(con, "protein", snapshot) == 0
    assert not list((tmp_path / "data").rglob("publication/*.parquet"))


def test_latest_done_skips_a_publication_not_done(tmp_path):
    lake.create(tmp_path)
    with lake.connect(tmp_path) as con:
        first, at_first = publish(con, DAY1, contig=ROWS)
        second, at_second = publish(con, DAY2, contig=ROWS)

        assert lake.latest_done(con, {first}) == at_first
        assert lake.latest_done(con, {first, second}) == at_second
        assert count(con, "contig", at_first) == 2


@pytest.mark.parametrize("holder_reads_only", [False, True])
def test_a_second_process_finds_the_lake_locked(tmp_path, holder_reads_only):
    lake.create(tmp_path)
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys; from pathlib import Path; from proteins.dataset import lake;"
            f"con = lake.connect(Path(sys.argv[1]), read_only={holder_reads_only});"
            "print('open', flush=True); sys.stdin.read()",
            str(tmp_path),
        ],
        cwd=REPOSITORY,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline() == "open\n"
        with pytest.raises(lake.LakeLocked):
            lake.connect(tmp_path, read_only=not holder_reads_only)
    finally:
        holder.communicate()
    lake.connect(tmp_path).close()


def test_checksum_is_pinned_and_sees_rows_and_columns_change(tmp_path):
    lake.create(tmp_path)
    with lake.connect(tmp_path) as con:
        con.execute(f"INSERT INTO lake.contig VALUES {ROWS}")
        stored = lake.checksum(con, "contig", "lake.contig")

        assert stored == {
            "rows": 2,
            "hi": 30703242114961656053,
            "lo": 23355535317026557667,
        }
        for changed in (
            f"(SELECT id AS assembly_id, assembly_id AS id, * EXCLUDE (id, assembly_id) FROM {CONTIGS})",
            f"(SELECT * REPLACE (coalesce(original_name, 'null') AS original_name) FROM {CONTIGS})",
            f"(FROM {CONTIGS} LIMIT 1)",
        ):
            assert lake.checksum(con, "contig", changed) != stored
        assert (
            lake.checksum(con, "contig", f"(FROM {CONTIGS} ORDER BY id DESC)") == stored
        )
