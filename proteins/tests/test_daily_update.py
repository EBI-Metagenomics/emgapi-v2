import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from functools import cache
from unittest.mock import patch
from uuid import uuid4

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from django.db import connections

from analyses.models import Study
from proteins.accessioning.assembly_proteins import accession_assembly_proteins
from proteins.accessioning.predicted_genes import read_predicted_genes
from proteins.dataset import lake, parquet_files
from proteins.dataset.build import build_mgyp_database
from proteins.dataset.export import daily_update
from proteins.dataset.parquet_files import DatasetError
from proteins.routers import MGYP
from proteins.tests.conftest import (
    FIXTURES,
    SCHEMA_SQL,
    Killed,
    hold_lake,
    make_analysis,
    make_study,
    owner_dsn,
    query,
    read_published,
)
from workflows.flows.protein_ingestion import update_protein_dataset as flows

pytestmark = [
    pytest.mark.django_db(databases=["default", MGYP], transaction=True),
    pytest.mark.usefixtures("mgyp_as_accession", "prefect_harness"),
]

D0, D1, D2, D3 = (
    date(2026, 9, 30),
    date(2026, 10, 1),
    date(2026, 10, 2),
    date(2026, 10, 3),
)
# The rows the staged rows give each table of the protein dataset.
FROM_STAGED = {
    "protein": "SELECT id, hash, sequence FROM proteindb.staged_protein",
    "contig": "SELECT c.id, p.assembly_id, c.name, c.original_name, c.length, c.hash, c.kmer_coverage"
    " FROM proteindb.staged_contig c"
    " JOIN proteindb.assembly_proteins p ON p.id = c.assembly_proteins_id",
    "occurrence": "SELECT o.id, o.protein_id, o.contig_id, p.assembly_id, o.start_position,"
    " o.end_position, o.strand FROM proteindb.staged_occurrence o"
    " JOIN proteindb.assembly_proteins p ON p.id = o.assembly_proteins_id",
    "occurrence_analysis": "SELECT id, assembly_proteins_id, gene_caller_id, truncation"
    " FROM proteindb.staged_occurrence",
}
TABLES = tuple(FROM_STAGED)


@cache
def read(assembly):
    # ERZ102 is a copy of ERZ101: the same contigs in another assembly.
    if assembly in ("ERZ101", "ERZ102"):
        return read_predicted_genes(
            *(FIXTURES / f"ERZ101.{suffix}" for suffix in ("faa.gz", "gff.gz")),
            FIXTURES / "ERZ101.fasta.gz",
            FIXTURES / "ERZ101_mapping.csv",
        )
    return read_published(assembly)


@pytest.fixture
def study():
    return make_study("PRJ1")


def as_another_job(function, *args):
    """Runs function in a thread, so that it has its own connections and commits, as another job does."""

    def run_and_close():
        try:
            return function(*args)
        finally:
            connections.close_all()

    with ThreadPoolExecutor(1) as pool:
        return pool.submit(run_and_close).result()


@pytest.fixture
def stage(study):
    """Accessions an assembly for a new analysis of it, by default one emgapi-v2 knows."""

    def stage(assembly, version="V6", known=True, input=None):
        analysis = make_analysis(study, assembly, version)
        # Few connections, so that 8 xdist workers stay within the server's limit.
        accession_assembly_proteins(
            assembly,
            "assembly_analysis",
            analysis.pipeline_major_minor,
            input or read(assembly),
            analysis.accession,
            threads=4,
        )
        if not known:
            id = analysis.id
            analysis.delete()
            analysis.id = id
        return analysis

    return stage


@pytest.fixture
def root(tmp_path, monkeypatch):
    lake.create(tmp_path)
    monkeypatch.setattr(flows.EMG_CONFIG.proteins, "dataset_dir", str(tmp_path))
    return tmp_path


def run(day, retries=0, **kwargs):
    with patch.object(flows, "datetime") as now:
        now.now.return_value = datetime(
            day.year, day.month, day.day, 2, tzinfo=timezone.utc
        )
        return flows.update_protein_dataset.with_options(
            retries=retries, retry_delay_seconds=0
        )(**kwargs)


def staged():
    return {
        table: sorted(
            query(sql),
            key=repr,
        )
        for table, sql in FROM_STAGED.items()
    }


NOTHING_STAGED = {table: [] for table in TABLES}


def read_lake(root, sql, as_of=None):
    """Runs sql on the lake, where {at} reads the latest publication done by `as_of`, by default of all."""
    done = {
        uuid
        for uuid, day in query(
            "SELECT uuid, day FROM proteindb.dataset_update WHERE status = 'done'"
        )
        if as_of is None or day <= as_of
    }
    with lake.connect(root, read_only=True) as con:
        at = f"AT (VERSION => {lake.latest_done(con, done)})"
        return con.execute(sql.format(at=at)).fetchall()


def columns(table):
    return ", ".join(parquet_files.SCHEMAS[table].names)


def in_dataset(root, as_of=None):
    return {
        table: sorted(
            read_lake(
                root,
                f"SELECT {columns(table)} FROM {lake.table_name(table)} {{at}}",
                as_of,
            ),
            key=repr,
        )
        for table in TABLES
    }


def added(root, table, day):
    """The rows that the publication of `day` added to `table`."""
    ((uuid,),) = query(
        "SELECT uuid FROM proteindb.dataset_update WHERE day = %s AND status = 'done'",
        [day],
    )
    with lake.connect(root, read_only=True) as con:
        at = lake.latest_done(con, {uuid})
        return sorted(
            con.execute(
                f"SELECT {columns(table)} FROM lake.table_insertions('{table}', {at}, {at})"
            ).fetchall()
        )


def joined(*days):
    return {
        table: sorted((row for day in days for row in day[table]), key=repr)
        for table in TABLES
    }


def written(root):
    """The lake's latest snapshot, and each of its data files with what would change if it were rewritten."""
    with lake.connect(root, read_only=True) as con:
        (snapshot,) = con.execute("SELECT id FROM lake.current_snapshot()").fetchone()
    return snapshot, {
        str(path.relative_to(root)): (path.stat().st_size, path.stat().st_mtime_ns)
        for path in sorted((root / "data").rglob("*"))
        if path.is_file()
    }


def snapshot(root, as_of=None):
    return set(
        read_lake(
            root,
            "SELECT assembly_accession, pipeline_version, analysis_accession"
            " FROM lake.metadata.assembly_proteins {at}",
            as_of,
        )
    )


def records(analyses):
    return {
        (a.assembly.first_accession, a.pipeline_major_minor, a.accession)
        for a in analyses
    }


def statuses():
    return query("SELECT day, status FROM proteindb.dataset_update ORDER BY id")


def test_two_days_of_updates_hold_every_staged_row_once(root, stage):
    first = [stage("ERZ101"), stage("ERZ29562087")]
    day1 = staged()
    run(D1)
    second = [stage("ERZ25069264"), stage("ERZ29895170"), stage("ERZ102")]
    day2 = staged()
    run(D2)

    # ERZ102 has ERZ101's contigs, and keeps its own: contigs are unique within an assembly only.
    assert in_dataset(root) == joined(day1, day2)
    assert in_dataset(root, D1) == day1
    assert staged() == NOTHING_STAGED
    prefixes = read_lake(root, "SELECT hash, prefix FROM lake.protein {at}")
    assert prefixes and all(prefix == hash[0] >> 2 for hash, prefix in prefixes)
    assert sorted(
        (day, len(ids))
        for day, ids in read_lake(
            root, "SELECT day, assembly_proteins_ids FROM lake.publication {at}"
        )
    ) == [(D1, 2), (D2, 3)]
    assert snapshot(root) == records(first + second)
    assert snapshot(root, D1) == records(first)
    # Each record's assembly is in metadata/assemblies.
    assert set(
        read_lake(
            root,
            "SELECT assembly_id, assembly_accession FROM lake.metadata.assembly_proteins {at}",
        )
    ) == set(read_lake(root, "SELECT id, accession FROM lake.metadata.assemblies {at}"))
    assert query(
        "SELECT day, status, assembly_proteins, proteins, contigs, occurrences"
        " FROM proteindb.dataset_update ORDER BY id"
    ) == [
        (D1, "done", 2, *(len(day1[t]) for t in TABLES[:3])),
        (D2, "done", 3, *(len(day2[t]) for t in TABLES[:3])),
    ]


@pytest.mark.parametrize("days", ["same-day", "two-days", "two-days-crash"])
def test_records_of_one_assembly_share_its_contigs_and_occurrences(root, stage, days):
    stage("ERZ101")
    first = staged()
    if days != "same-day":
        run(D1)
    stage("ERZ101", "V6.1")
    if days == "two-days-crash":
        original = daily_update.publish

        def crashing(*args):
            original(*args)
            raise Killed()

        with (
            patch.object(daily_update, "publish", crashing),
            pytest.raises(Killed),
        ):
            run(D2)
    run(D2)

    ((v61,),) = query(
        "SELECT id FROM proteindb.assembly_proteins WHERE pipeline_version = '6.1'"
    )
    # The second record adds only its links, to the first record's occurrences.
    links = [(id, v61, *call) for id, _, *call in first["occurrence_analysis"]]
    assert in_dataset(root) == joined(
        first, {**NOTHING_STAGED, "occurrence_analysis": links}
    )
    # The rows written: none on the second day, whose record's are all the first's.
    assert query(
        "SELECT contigs, occurrences FROM proteindb.dataset_update"
        " WHERE day = %s AND status = 'done'",
        [D2],
    ) == [
        (
            (len(first["contig"]), len(first["occurrence"]))
            if days == "same-day"
            else (0, 0)
        )
    ]
    assert staged() == NOTHING_STAGED


def test_a_gene_called_by_two_callers_is_one_occurrence_with_a_link_for_each(
    root, stage
):
    stage("ERZ101")
    first = staged()
    erz101 = read("ERZ101")
    stage(
        "ERZ101",
        "V6.1",
        input=erz101._replace(
            occurrences=[
                o._replace(
                    caller_name="Prodigal", caller_version="2.6.3", truncation="10"
                )
                for o in erz101.occurrences
            ]
        ),
    )
    run(D1)

    ((v61,),) = query(
        "SELECT id FROM proteindb.assembly_proteins WHERE pipeline_version = '6.1'"
    )
    ((prodigal,),) = query(
        "SELECT id FROM proteindb.gene_caller WHERE name = 'Prodigal'"
    )
    links = [(id, v61, prodigal, "10") for id, *_ in first["occurrence_analysis"]]
    assert in_dataset(root) == joined(
        first, {**NOTHING_STAGED, "occurrence_analysis": links}
    )


def test_copies_of_a_contig_in_one_record_are_one_contig_with_their_genes_merged(
    root, stage
):
    erz101 = read("ERZ101")
    copied = erz101.contigs[0]
    copy = copied._replace(name=f"{copied.name}_copy")
    stage(
        "ERZ101",
        input=erz101._replace(
            contigs=[*erz101.contigs, copy],
            occurrences=[
                *erz101.occurrences,
                *(
                    o._replace(gene_id=f"{o.gene_id}_copy", contig=copy.name)
                    for o in erz101.occurrences
                    if o.contig == copied.name
                ),
            ],
        ),
    )
    lowest = query("SELECT min(id) FROM proteindb.staged_contig GROUP BY hash")
    links = query(
        "SELECT min(o.id) FROM proteindb.staged_occurrence o"
        " JOIN proteindb.staged_contig c ON c.id = o.contig_id"
        " GROUP BY c.hash, o.start_position, o.end_position, o.strand, o.protein_id"
    )
    run(D1)

    dataset = in_dataset(root)
    assert sorted((id,) for id, *_ in dataset["contig"]) == sorted(lowest)
    assert {contig_id for _, _, contig_id, *_ in dataset["occurrence"]} <= {
        id for id, *_ in dataset["contig"]
    }
    assert sorted((id,) for id, *_ in dataset["occurrence"]) == sorted(links)
    assert sorted((id,) for id, *_ in dataset["occurrence_analysis"]) == sorted(links)


@pytest.mark.parametrize("occurrences_on", ["contigs", "contig-copies"])
def test_an_assembly_holding_a_contig_and_an_occurrence_twice_matches_their_lowest_ids(
    root, stage, occurrences_on
):
    stage("ERZ101")
    run(D1)
    # As migrated data may have: each contig and occurrence again, with a higher id, and the
    # occurrences either on their contigs or on the contigs' copies.
    with lake.connect(root) as con:
        con.execute("BEGIN")
        if occurrences_on == "contig-copies":
            con.execute(f"UPDATE lake.occurrence SET contig_id = contig_id + {10**9}")
        for table in ("contig", "occurrence"):
            con.execute(
                f"INSERT INTO lake.{table} SELECT * REPLACE (id + {10**9} AS id) FROM lake.{table}"
            )
        con.execute("COMMIT")
    originals = {id for id, *_ in added(root, "occurrence", D1)}

    stage("ERZ101", "V6.1")
    run(D2)

    assert added(root, "contig", D2) == []
    assert added(root, "occurrence", D2) == []
    assert sorted(id for id, *_ in added(root, "occurrence_analysis", D2)) == sorted(
        originals
    )


def test_an_update_on_a_lake_of_migrated_files_matches_their_rows_and_follows_their_ids(
    root, stage, tmp_path_factory, monkeypatch
):
    stage("ERZ101")
    first = staged()
    run(D1)
    # The migration's lake: day D1's rows in files of the protein dataset's types, registered as the
    # lake's first publication, and the MGYP database built from it.
    with lake.connect(root, read_only=True) as con:
        (publication,) = lake.publications(con)
        rows = {
            table: con.sql(f"FROM {lake.table_name(table)}").to_arrow_table()
            for table in lake.TABLES
        }
    migrated = tmp_path_factory.mktemp("migrated")
    lake.create(migrated)
    with lake.connect(migrated) as con:
        con.execute("BEGIN")
        for table, values in rows.items():
            types = parquet_files.SCHEMAS[table]
            if table == "protein":
                types = types.append(pa.field("prefix", pa.int8(), False))
            path = migrated / "data/migration" / f"{table}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(values.cast(types), path)
            schema, _, name = table.rpartition("/")
            con.execute(
                "CALL ducklake_add_data_files('lake', ?, ?, schema => ?)",
                [name, str(path), schema or "main"],
            )
        lake.insert_publication(
            con, uuid4(), D1, publication.assembly_proteins_ids, publication.checksums
        )
        con.execute("COMMIT")
    with psycopg.connect(owner_dsn(), autocommit=True) as conn:
        conn.execute("DROP SCHEMA proteindb CASCADE")
        conn.execute(SCHEMA_SQL.read_text())
    build_mgyp_database(owner_dsn(), migrated)
    monkeypatch.setattr(flows.EMG_CONFIG.proteins, "dataset_dir", str(migrated))

    stage("ERZ29562087")
    new = staged()
    stage("ERZ101", "V6.1")
    run(D2)

    # The reanalysis adds only its links, to the migrated occurrences, and the new assembly's rows
    # take ids after the migrated ones.
    ((v61,),) = query(
        "SELECT id FROM proteindb.assembly_proteins WHERE pipeline_version = '6.1'"
    )
    links = [(id, v61, *call) for id, _, *call in first["occurrence_analysis"]]
    assert in_dataset(migrated) == joined(
        first, new, {**NOTHING_STAGED, "occurrence_analysis": links}
    )
    for table in TABLES[:3]:
        assert min(id for id, *_ in new[table]) > max(id for id, *_ in first[table])


def test_a_day_with_nothing_staged_is_published(root):
    run(D1)
    assert statuses() == [(D1, "done")]
    assert in_dataset(root) == NOTHING_STAGED


def test_a_second_update_on_the_same_date_writes_nothing(root, stage):
    stage("ERZ101")
    run(D1)
    before = written(root)
    stage("ERZ29562087")
    waiting = staged()

    run(D1)
    assert written(root) == before
    assert staged() == waiting
    assert statuses() == [(D1, "done")]


# Each step, by the module whose function it is.
STEPS = {
    "read_staged_rows": daily_update,
    "publish": daily_update,
    "read_back": lake,
    "back_up": lake,
    "finish_update": daily_update,
}


@pytest.mark.parametrize(
    "error", [RuntimeError("crash"), Killed()], ids=["error", "kill"]
)
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("step", STEPS)
def test_a_crash_at_each_step_ends_as_an_uninterrupted_update(
    root, stage, step, when, error
):
    stage("ERZ101")
    stage("ERZ29562087")
    expected = staged()
    original = getattr(STEPS[step], step)

    def crashing(*args, **kwargs):
        if when == "after":
            original(*args, **kwargs)
        raise error

    with patch.object(STEPS[step], step, crashing), pytest.raises(type(error)):
        run(D1)
    published = step in ("read_back", "back_up", "finish_update") or (
        step,
        when,
    ) == ("publish", "after")
    if (step, when) == ("finish_update", "after"):
        assert statuses() == [(D1, "done")]
    elif isinstance(error, Killed):
        assert statuses() == [(D1, "running")]
    else:
        assert query("SELECT status, message FROM proteindb.dataset_update") == [
            ("failed", "RuntimeError: crash")
        ]
    before = written(root)

    run(D1)

    assert in_dataset(root) == expected
    assert staged() == NOTHING_STAGED
    assert [status for _, status in statuses()] == (
        ["done"] if published else ["failed", "done"]
    )
    if published:
        # The rerun finishes the published update, and adds nothing to the lake.
        assert written(root) == before

    after = written(root)
    run(D1)
    assert written(root) == after


@pytest.mark.parametrize(
    "step", ["read_staged_rows", "publish"], ids=["before-commit", "after-commit"]
)
def test_a_failed_update_is_retried_once_in_the_same_run(root, stage, step):
    stage("ERZ101")
    expected = staged()
    original = getattr(daily_update, step)
    errors = [RuntimeError("crash")]

    def failing_once(*args):
        result = original(*args)
        if errors:
            raise errors.pop()
        return result

    with patch.object(daily_update, step, failing_once):
        run(D1, retries=1)

    assert in_dataset(root) == expected
    assert staged() == NOTHING_STAGED
    # After the commit, the retry finishes the failed update, and has nothing left to do.
    assert statuses() == (
        [(D1, "done")] if step == "publish" else [(D1, "failed"), (D1, "done")]
    )


def test_a_publication_whose_files_were_deleted_stops_updates_until_the_catalogue_is_restored(
    root, stage
):
    stage("ERZ101")
    day1 = staged()
    run(D1)
    stage("ERZ29562087")
    day2 = staged()
    _, before = written(root)
    # The commit reports an error although it took effect, and DuckLake deletes the files it wrote
    # (duckdb/ducklake#1685).
    with (
        patch.object(daily_update, "finalise", side_effect=RuntimeError("commit")),
        pytest.raises(RuntimeError),
    ):
        run(D2)
    for path in written(root)[1].keys() - before.keys():
        (root / path).unlink()

    with pytest.raises(DatasetError, match="could not be read back"):
        run(D2)
    assert staged() == day2

    # Restored from its latest backup, which lacks that publication, as DuckLake documents.
    (root / lake.CATALOGUE).unlink()
    (root / f"{lake.CATALOGUE}.wal").unlink(missing_ok=True)
    (backup,) = (root / lake.BACKUPS).iterdir()
    shutil.copy(backup, root / lake.CATALOGUE)
    run(D2)
    assert in_dataset(root) == joined(day1, day2)
    assert staged() == NOTHING_STAGED
    assert statuses() == [(D1, "done"), (D2, "failed"), (D2, "failed"), (D2, "done")]


def test_each_update_backs_up_the_catalogue_and_keeps_the_latest_backups(
    root, monkeypatch
):
    monkeypatch.setattr(lake, "KEPT_BACKUPS", 2)
    for day in (D1, D2, D3):
        run(day)
    assert sorted(path.name for path in (root / lake.BACKUPS).iterdir()) == [
        f"{day}-{uuid}.ducklake"
        for day, uuid in query(
            "SELECT day, uuid FROM proteindb.dataset_update ORDER BY day"
        )[1:]
    ]


def test_a_done_update_missing_from_the_lake_stops_every_update_and_names_its_day(
    root, stage
):
    stage("ERZ101")
    run(D1)
    # As after a restore of the catalogue from a backup older than the update of D1.
    (root / lake.CATALOGUE).unlink()
    lake.create(root)
    stage("ERZ29562087")
    waiting = staged()

    for day in (D1, D2):
        with pytest.raises(daily_update.DatasetUpdateError, match=str(D1)):
            run(day)
    assert staged() == waiting
    # Each stopped update has a row, for the status report.
    assert query(
        "SELECT day, status, message FROM proteindb.dataset_update ORDER BY id"
    )[1:] == [
        (
            day,
            "failed",
            f"DatasetUpdateError: The protein dataset lacks the done updates of {D1},"
            " whose staged rows are deleted",
        )
        for day in (D1, D2)
    ]


def test_a_publication_that_dataset_update_lacks_stops_the_update(root, stage):
    stage("ERZ101")
    run(D1)
    # As after a restore of the MGYP database to before an update that published.
    lost = uuid4()
    with lake.connect(root) as con:
        lake.insert_publication(con, lost, D0, [], {})
    stage("ERZ29562087")
    before, waiting = written(root), staged()

    with pytest.raises(daily_update.DatasetUpdateError, match=str(lost)):
        run(D2)
    assert written(root) == before
    assert staged() == waiting
    assert statuses() == [(D1, "done"), (D2, "failed")]


def test_an_update_given_a_lost_updates_id_by_a_restore_does_not_take_its_publication(
    root, stage
):
    stage("ERZ101")
    run(D1)
    stage("ERZ29562087")
    waiting = staged()
    with (
        patch.object(daily_update, "finalise", side_effect=RuntimeError("crash")),
        pytest.raises(RuntimeError),
    ):
        run(D2)
    # As after a restore of the MGYP database to before that update, which issues its id again.
    with psycopg.connect(owner_dsn(), autocommit=True) as conn:
        lost_id, lost_uuid = conn.execute(
            "DELETE FROM dataset_update WHERE day = %s RETURNING id, uuid", [D2]
        ).fetchone()
        conn.execute(
            f"ALTER TABLE dataset_update ALTER COLUMN id RESTART WITH {lost_id}"
        )
    before = written(root)

    for _ in range(2):
        with pytest.raises(daily_update.DatasetUpdateError, match=str(lost_uuid)):
            run(D2)
    # The second run finds the first's row, with the lost update's id, and still leaves the publication alone.
    assert query(
        "SELECT id, status FROM proteindb.dataset_update WHERE day = %s ORDER BY id",
        [D2],
    ) == [(lost_id, "failed"), (lost_id + 1, "failed")]
    assert written(root) == before
    assert staged() == waiting


@pytest.mark.parametrize("holder_reads_only", [False, True], ids=["update", "dump"])
def test_an_update_that_finds_the_lake_held_is_skipped_and_changes_nothing(
    root, stage, holder_reads_only
):
    stage("ERZ101")
    waiting = staged()

    with hold_lake(root, holder_reads_only):
        state = run(D1, return_state=True)
    assert state.is_completed() and state.name == "Skipped"
    assert state.message == f"Another process has {root / lake.CATALOGUE} open"
    assert statuses() == []
    assert staged() == waiting

    run(D1)
    assert in_dataset(root) == waiting


def run_while_another_job_commits(stage, late):
    """Runs the update of D1, with another job committing the analysis `late` once the update has chosen its records.

    :return: The late analysis.
    """
    choose = daily_update.choose_assembly_proteins
    committed = []

    def choose_then_commit_another():
        chosen = choose()
        committed.append(as_another_job(stage, *late))
        return chosen

    with patch.object(
        daily_update, "choose_assembly_proteins", choose_then_commit_another
    ):
        run(D1)
    return committed[0]


@pytest.mark.parametrize(
    "late",
    [("ERZ102", "V6"), ("ERZ29562087", "V6")],
    ids=["known-proteins", "new-protein"],
)
def test_an_analysis_committed_while_an_update_reads_waits_for_the_next(
    root, stage, late
):
    first = stage("ERZ101")
    expected = staged()
    analysis = run_while_another_job_commits(stage, late)

    assert in_dataset(root) == expected
    waiting = staged()
    assert waiting["occurrence"]
    assert {mgya for _, _, mgya in snapshot(root)} == {first.accession}

    run(D2)
    assert in_dataset(root) == joined(expected, waiting)
    assert {mgya for _, _, mgya in snapshot(root)} == {
        first.accession,
        analysis.accession,
    }
    assert staged() == NOTHING_STAGED


@pytest.mark.parametrize(
    "late",
    [("ERZ102", "V6"), ("ERZ29562087", "V6")],
    ids=["known-proteins", "new-protein"],
)
def test_a_rebuild_after_an_analysis_committed_while_an_update_read_stages_it_once(
    root, stage, late
):
    stage("ERZ101")
    analysis = run_while_another_job_commits(stage, late)
    expected, waiting = in_dataset(root), staged()
    ((last,),) = query("SELECT last_value FROM proteindb.protein_id_seq")

    # The MGYP database is lost, with the late analysis's record, and rebuilt from day D1.
    with psycopg.connect(owner_dsn(), autocommit=True) as conn:
        conn.execute("DROP SCHEMA proteindb CASCADE")
        conn.execute(SCHEMA_SQL.read_text())
    build_mgyp_database(owner_dsn(), root, rebuild=True, protein_id_start=last + 1)
    accession_assembly_proteins(
        late[0],
        "assembly_analysis",
        analysis.pipeline_major_minor,
        read(late[0]),
        analysis.accession,
        threads=4,
    )
    assert {table: len(rows) for table, rows in staged().items()} == {
        table: len(rows) for table, rows in waiting.items()
    }

    run(D2)
    assert {table: len(rows) for table, rows in in_dataset(root).items()} == {
        table: len(expected[table]) + len(waiting[table]) for table in TABLES
    }
    assert staged() == NOTHING_STAGED


def test_a_record_whose_mgya_is_not_in_emgapi_is_withheld_and_the_rest_loaded(
    root, stage, study
):
    known = stage("ERZ101")
    unknown = stage("ERZ29562087", known=False)
    expected = staged()

    run(D1)
    assert in_dataset(root) == expected
    assert {mgya for _, _, mgya in snapshot(root)} == {known.accession}

    # Back in the next day's snapshot once emgapi-v2 has the analysis again.
    unknown.save(force_insert=True)
    run(D2)
    assert {mgya for _, _, mgya in snapshot(root)} == {
        known.accession,
        unknown.accession,
    }


def test_a_rebuild_restores_a_withheld_record_and_never_gives_its_id_to_another(
    root, stage
):
    stage("ERZ101")
    withheld = stage("ERZ29562087", known=False)
    run(D1)
    before = in_dataset(root)
    ((last,),) = query("SELECT last_value FROM proteindb.protein_id_seq")
    ((withheld_id,),) = query(
        "SELECT id FROM proteindb.assembly_proteins WHERE analysis_accession = %s",
        [withheld.accession],
    )

    # The MGYP database is lost and rebuilt from day D1, whose snapshot withholds the record.
    with psycopg.connect(owner_dsn(), autocommit=True) as conn:
        conn.execute("DROP SCHEMA proteindb CASCADE")
        conn.execute(SCHEMA_SQL.read_text())
    build_mgyp_database(owner_dsn(), root, rebuild=True, protein_id_start=last + 1)
    unrelated = stage("ERZ25069264")
    withheld.save(force_insert=True)
    accession_assembly_proteins(
        "ERZ29562087",
        "assembly_analysis",
        withheld.pipeline_major_minor,
        read("ERZ29562087"),
        withheld.accession,
        threads=4,
    )
    added = staged()

    run(D2)
    ids = dict(query("SELECT analysis_accession, id FROM proteindb.assembly_proteins"))
    assert ids[withheld.accession] == withheld_id != ids[unrelated.accession]
    assert (withheld_id, withheld.accession) in set(
        read_lake(
            root,
            "SELECT assembly_proteins_id, analysis_accession FROM lake.metadata.assembly_proteins {at}",
        )
    )
    assert in_dataset(root) == joined(before, added)


def test_a_flag_changed_in_emgapi_is_in_the_next_snapshot_both_ways(root, stage, study):
    stage("ERZ101")
    privacy = []
    for day, private in ((D1, False), (D2, True), (D3, False)):
        Study.objects.filter(pk=study.pk).update(is_private=private)
        run(day)
        privacy += [
            private
            for (private,) in read_lake(
                root, "SELECT is_private FROM lake.metadata.assembly_proteins {at}"
            )
        ]
    assert privacy == [False, True, False]
