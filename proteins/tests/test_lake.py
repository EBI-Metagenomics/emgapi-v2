import shutil
from datetime import date
from uuid import uuid4

import pytest

from proteins.dataset import lake
from proteins.dataset.parquet_files import DatasetError
from proteins.tests.conftest import hold_lake

DAY1, DAY2 = date(2026, 9, 1), date(2026, 9, 2)
ROWS = "(2, 7, 'c2', NULL, 90, '\\x00\\xff'::BLOB, NULL), (1, 7, 'c1', 'NODE_1', 120, '\\x01'::BLOB, 3.5)"
CONTIGS = f"(SELECT * FROM (VALUES {ROWS}) v(id, assembly_id, name, original_name, length, hash, kmer_coverage))"


def publish(con, day, **rows):
    """Inserts rows, given as SQL VALUES by table, and a publication record with their checksums, in one commit."""
    uuid = uuid4()
    checksums = {}
    for table in lake.TABLES:
        source = f"(FROM {lake.table_name(table)} LIMIT 0)"
        if table in rows:
            names = ", ".join(c for c, *_ in con.execute(source).description)
            source = f"(SELECT * FROM (VALUES {rows[table]}) v({names}))"
        checksums[table] = lake.checksum(con, table, source)
    con.execute("BEGIN")
    for table, values in rows.items():
        con.execute(f"INSERT INTO {lake.table_name(table)} VALUES {values}")
    lake.insert_publication(con, uuid, day, [], checksums)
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
        for table in [*lake.TABLES, "publication"]:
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
    with hold_lake(tmp_path, holder_reads_only), pytest.raises(lake.LakeLocked):
        lake.connect(tmp_path, read_only=not holder_reads_only)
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

        # Beyond 64 bits, as hi and lo are, a checksum is stored exactly.
        lake.insert_publication(con, uuid4(), DAY1, [1], {"contig": stored})
        assert con.execute("SELECT checksums FROM lake.publication").fetchall() == [
            ({"contig": stored},)
        ]


def test_read_back_passes_a_publication_and_stops_on_a_lost_file_or_other_rows(
    tmp_path,
):
    lake.create(tmp_path)
    with lake.connect(tmp_path) as con:
        publish(con, DAY1, contig=ROWS, **{"metadata/assemblies": "(7, 'ERZ1')"})
        before = set((tmp_path / "data").rglob("*.parquet"))
        publish(con, DAY2, contig=ROWS)
        first, second = lake.publications(con)
        lake.read_back(con, first)
        lake.read_back(con, second)

        with pytest.raises(DatasetError, match="does not match its record in contig"):
            lake.read_back(
                con,
                second._replace(
                    checksums={
                        **second.checksums,
                        "contig": {"rows": 2, "hi": 0, "lo": 0},
                    }
                ),
            )
        # As DuckLake deletes the files of a commit that reported an error (duckdb/ducklake#1685).
        (lost,) = set((tmp_path / "data").rglob("*.parquet")) - before
        lost.unlink()
        with pytest.raises(
            DatasetError, match=f"{second.uuid} of {DAY2} could not be read back"
        ):
            lake.read_back(con, second)
        lake.read_back(con, first)


def test_sync_files_syncs_the_files_a_publication_added_and_their_directories(
    tmp_path, monkeypatch
):
    lake.create(tmp_path)
    with lake.connect(tmp_path) as con:
        publish(con, DAY1, contig=ROWS)
        before = set((tmp_path / "data").rglob("*.parquet"))
        publish(con, DAY2, contig=ROWS, **{"metadata/assemblies": "(7, 'ERZ1')"})
        synced = []
        monkeypatch.setattr(lake, "_fsync", synced.append)
        lake.sync_files(con, tmp_path, lake.publications(con)[-1])

    data = tmp_path / "data"
    assert sorted(synced) == sorted(
        [
            *(set(data.rglob("*.parquet")) - before),
            tmp_path,
            data,
            data / "main",
            data / "main/contig",
            data / "metadata",
            data / "metadata/assemblies",
        ]
    )


def test_a_backup_stands_alone_in_place_of_the_catalogue(tmp_path):
    lake.create(tmp_path)
    backups = tmp_path / lake.BACKUPS
    # What a backup killed before its rename leaves.
    (backups / ".killed.tmp").touch()
    (backups / ".killed.tmp.wal").touch()
    with lake.connect(tmp_path) as con:
        uuid, snapshot = publish(con, DAY1, contig=ROWS)
        lake.back_up(con, tmp_path, lake.publications(con)[-1])
        publish(con, DAY2, contig=ROWS)
    (backup,) = backups.iterdir()
    assert backup.name == f"{DAY1}-{uuid}.ducklake"

    # Restored as DuckLake documents, with the lost catalogue's WAL removed.
    (tmp_path / lake.CATALOGUE).unlink()
    (tmp_path / f"{lake.CATALOGUE}.wal").unlink(missing_ok=True)
    shutil.copy(backup, tmp_path / lake.CATALOGUE)
    with lake.connect(tmp_path, read_only=True) as con:
        (publication,) = lake.publications(con)
        assert (publication.uuid, publication.snapshot) == (uuid, snapshot)
        assert count(con, "contig", snapshot) == 2
        lake.read_back(con, publication)
