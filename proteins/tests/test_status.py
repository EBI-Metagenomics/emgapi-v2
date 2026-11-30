from datetime import date, datetime, timedelta, timezone

import pytest

from analyses.models import Analysis
from proteins import status as status_module
from proteins.models import AssemblyProteins, GeneCaller
from proteins.routers import MGYP
from proteins.status import status
from proteins.tests.conftest import make_analysis, make_study, query, write_v1_analyses
from workflows.flows.proteins import check_proteins_status as flow

pytestmark = [
    pytest.mark.django_db(databases=["default", MGYP], transaction=True),
    pytest.mark.usefixtures("mgyp_as_accession", "prefect_harness"),
]

D0, D1 = date(2026, 9, 30), date(2026, 10, 1)


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setattr(flow.EMG_CONFIG.proteins, "dataset_dir", str(tmp_path))
    return tmp_path


def record(mgya, staged_ago):
    """An assembly proteins record with one protein staged that long ago."""
    ((id,),) = query(
        "WITH a AS (INSERT INTO proteindb.assembly (accession) VALUES (%s) RETURNING id)"
        " INSERT INTO proteindb.assembly_proteins"
        " (assembly_id, source, pipeline_version, analysis_accession)"
        " SELECT id, 'assembly_analysis', '6.0', %s FROM a RETURNING id",
        [f"ERZ-{mgya}", mgya],
    )
    query(
        "INSERT INTO proteindb.staged_protein"
        " (id, hash, sequence, assembly_proteins_id, staged_at)"
        " VALUES (%s, %s, 'M', %s, now() - %s)",
        [id, bytes(32), id, staged_ago],
    )


def done(day, finished_ago):
    query(
        "INSERT INTO proteindb.dataset_update (day, status, finished_at)"
        " VALUES (%s, 'done', now() - %s)",
        [day, finished_ago],
    )


def test_no_check_fails_on_a_healthy_state(root):
    study = make_study("PRJ1")
    v6 = make_analysis(study, "ERZ1")
    for n, version in enumerate(["V1", "V2", "V3", "V4", "V4.1", "V5"], start=2):
        make_analysis(study, f"ERZ{n}", version)
    record(v6.accession, timedelta(hours=47))
    done(D1, timedelta(hours=35))

    now = status(root)
    assert now.problems() == []
    flow.check_proteins_status()
    lines = now.report().splitlines()
    assert lines[-3:] == [
        "Annotated assembly analyses of pipeline versions with no gene-caller rule: none",
        "MGYAs of assembly proteins records in neither emgapi-v2 nor MGnify v1: 0",
        "MGYAs whose metadata is from MGnify v1: none, as the protein dataset has no v1/analyses.parquet",
    ]


def test_each_failed_check_is_reported_and_fails_the_flow(root, monkeypatch):
    study = make_study("PRJ1")
    for version in ("6.1", "6.2"):
        monkeypatch.delitem(
            GeneCaller.BY_PIPELINE_VERSION,
            (AssemblyProteins.Source.ASSEMBLY_ANALYSIS, version),
        )
    make_analysis(study, "ERZ1", "V6.2")
    make_analysis(study, "ERZ2", "V6.2")
    make_analysis(study, "ERZ3", "V6.1")
    make_analysis(study, "ERZ4", "V6.1", state=Analysis.AnalysisStates.ANALYSIS_STARTED)
    make_analysis(study, "ERZ5", "V4")
    record("MGYA99999999", timedelta(hours=49))
    done(D1, timedelta(hours=37))

    now = status(root)
    # Protein ids at the limit, without advancing the sequence that other tests share.
    monkeypatch.setattr(status_module, "MAX_PROTEIN_ID", now.last_protein_id)
    problems = [
        f"the last dataset update finished at {now.last_update}",
        f"rows have been staged since {now.oldest_staged}",
        f"protein ids are at {now.last_protein_id}, above 90% of {now.last_protein_id}",
        "annotated assembly analyses of pipeline versions with no gene-caller rule,"
        " which the listing skips: V6.1 1, V6.2 2",
        "1 MGYAs of assembly proteins records are in neither emgapi-v2 nor MGnify v1,"
        " so releases publish none of their proteins",
    ]
    assert now.problems() == problems
    assert (
        "MGYAs of assembly proteins records in neither emgapi-v2 nor MGnify v1: 1,"
        " for example MGYA99999999" in now.report()
    )
    with pytest.raises(flow.StatusCheckFailed, match="5 checks failed"):
        flow.check_proteins_status()


def test_counts_the_mgyas_from_v1_and_reports_its_copy_once_unused(root):
    v6 = make_analysis(make_study("PRJ1"), "ERZ1")
    record(v6.accession, timedelta(hours=1))
    # emgapi-v2 wins over the copy, so no record uses it.
    write_v1_analyses(root, v6.accession, "MGYA99999998")
    assert status(root).problems()[-1] == (
        "no MGYA's metadata is from MGnify v1 any more, so v1/analyses.parquet in the"
        " protein dataset can be deleted"
    )

    record("MGYA99999998", timedelta(hours=1))
    now = status(root)
    assert now.withheld == [] and now.from_v1 == 1
    assert "MGYAs whose metadata is from MGnify v1: 1" in now.report().splitlines()
    assert not any("v1" in problem for problem in now.problems())


def test_reports_every_dataset_update_started_in_the_last_day(root):
    now = datetime(2026, 10, 2, 8, tzinfo=timezone.utc)
    for day, outcome, hours_ago, message in [
        (D0, "failed", 25, "earlier"),
        (D1, "failed", 23, "RuntimeError: crash"),
        (D1, "done", 22.5, None),
    ]:
        query(
            "INSERT INTO proteindb.dataset_update (day, status, started_at, message)"
            " VALUES (%s, %s, %s, %s)",
            [day, outcome, now - timedelta(hours=hours_ago), message],
        )

    assert status(root, now).report().splitlines()[1:4] == [
        "Dataset updates started in the last day:",
        f"  day {D1}, started at 2026-10-01 09:00:00+00:00: failed, RuntimeError: crash",
        f"  day {D1}, started at 2026-10-01 09:30:00+00:00: done",
    ]
    assert status(root, now + timedelta(days=1)).report().splitlines()[1] == (
        "Dataset updates started in the last day: none"
    )
