import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from django.conf import settings
from django.db import transaction
from prefect import get_client
from prefect.client.schemas.actions import VariableCreate, VariableUpdate

from analyses.models import Analysis
from proteins.accessioning.predicted_genes import InvalidInput
from proteins.ingestion import assembly_analyses
from proteins.models import (
    AssemblyProteins,
    GeneCaller,
    StagedOccurrence,
    UnsupportedPipelineVersion,
)
from proteins.routers import MGYP
from proteins.tests.conftest import FIXTURES, make_analysis, make_study, query
from workflows.flows.protein_ingestion import ingest_assembly_proteins as flows

pytestmark = [
    pytest.mark.django_db(databases=["default", MGYP], transaction=True),
    pytest.mark.usefixtures("mgyp_as_accession"),
]


@pytest.fixture
def results(tmp_path, monkeypatch):
    """Lays out ERZ101's predicted genes as an assembly analysis's results of an ERZ, under the FTP results root."""
    monkeypatch.setattr(settings.EMG_CONFIG.slurm, "ftp_results_dir", str(tmp_path))

    def make(erz):
        directory = tmp_path / erz
        (directory / "cds").mkdir(parents=True)
        (directory / "qc").mkdir()
        for fixture, path in (
            ("faa.gz", f"cds/{erz}_predicted_cds.faa.gz"),
            ("gff.gz", f"cds/{erz}_predicted_cds.gff.gz"),
            ("fasta.gz", f"qc/{erz}_filtered_contigs.fasta.gz"),
        ):
            shutil.copy(FIXTURES / f"ERZ101.{fixture}", directory / path)
        return directory.relative_to(tmp_path)

    return make


def records():
    return sorted(
        AssemblyProteins.objects.values_list(
            "assembly__accession", "pipeline_version", "analysis_accession"
        )
    )


def test_lists_only_pending_analyses_of_versions_with_rules(results):
    a, b = make_study("PRJ1"), make_study("PRJ2")
    pending = make_analysis(a, "ERZ1", external_results_dir=results("ERZ1"))
    make_analysis(a, "ERZ2", state=Analysis.AnalysisStates.ANALYSIS_COMPLETED)
    make_analysis(a, "ERZ3", version="V5")
    make_analysis(a, "ERZ4", version="V4.1")
    recorded = make_analysis(a, "ERZ5", external_results_dir=results("ERZ5"))
    assembly_analyses.ingest_analysis(recorded.accession)
    # The lowest id is taken, though its study comes later.
    first = make_analysis(b, "ERZ6", version="V6.1")
    make_analysis(a, "ERZ6", version="V6.1")

    assert assembly_analyses.find_pending_analyses() == [pending, first]
    assert assembly_analyses.find_pending_analyses(a.accession) == [pending]
    assert assembly_analyses.find_pending_analyses(b.accession) == [first]


def test_chunks_hold_analyses_of_one_study():
    listed = [
        SimpleNamespace(study_id=study, accession=f"MGYA{n}")
        for n, study in enumerate([1, 1, 1, 2])
    ]
    assert assembly_analyses.chunk_by_study(listed, 2) == [
        ["MGYA0", "MGYA1"],
        ["MGYA2"],
        ["MGYA3"],
    ]


@pytest.mark.usefixtures("prefect_harness")
def test_listing_flow_starts_one_chunk_flow_for_each_chunk(monkeypatch):
    a, b = make_study("PRJ1"), make_study("PRJ2")
    listed = [make_analysis(a, f"ERZ{n}") for n in range(3)] + [
        make_analysis(b, "ERZ3")
    ]
    monkeypatch.setattr(flows.EMG_CONFIG.proteins, "ingestion_chunk_size", 2)
    monkeypatch.setattr(flows, "protein_ingestion_enabled", lambda: True)
    with patch.object(flows, "run_deployment") as run_deployment:
        assert flows.ingest_assembly_proteins() == 3
    assert [
        call.kwargs["parameters"]["analysis_accessions"]
        for call in run_deployment.call_args_list
    ] == [
        [listed[0].accession, listed[1].accession],
        [listed[2].accession],
        [listed[3].accession],
    ]


@pytest.mark.usefixtures("prefect_harness")
def test_listing_flow_starts_nothing_while_ingestion_is_off():
    make_analysis(make_study("PRJ1"), "ERZ1")
    with patch.object(flows, "run_deployment") as run_deployment:
        assert flows.ingest_assembly_proteins() == 0
    run_deployment.assert_not_called()


@pytest.mark.usefixtures("prefect_harness")
def test_ingestion_is_on_only_while_the_variable_is_true():
    assert not flows.protein_ingestion_enabled()
    with get_client(sync_client=True) as client:
        client.create_variable(VariableCreate(name=flows.INGESTION_SWITCH, value=True))
        try:
            assert flows.protein_ingestion_enabled()
            for value in (False, "true"):
                client.update_variable(
                    VariableUpdate(name=flows.INGESTION_SWITCH, value=value)
                )
                assert not flows.protein_ingestion_enabled()
        finally:
            client.delete_variable_by_name(flows.INGESTION_SWITCH)
    assert not flows.protein_ingestion_enabled()


@pytest.mark.usefixtures("prefect_harness")
def test_chunk_ingests_the_others_then_fails_naming_the_failed_analysis(results):
    study = make_study("PRJ1")
    good = make_analysis(study, "ERZ1", external_results_dir=results("ERZ1"))
    missing = make_analysis(
        study, "ERZ2", external_results_dir=results("ERZ2").parent / "x"
    )
    other = make_analysis(study, "ERZ3", external_results_dir=results("ERZ3"))

    with pytest.raises(
        flows.IngestionFailed, match=f"1 of 3 analyses: {missing.accession}$"
    ):
        flows.ingest_assembly_proteins_chunk(
            [good.accession, missing.accession, other.accession]
        )
    assert records() == [
        ("ERZ1", "6.0", good.accession),
        ("ERZ3", "6.0", other.accession),
    ]
    assert assembly_analyses.find_pending_analyses() == [missing]


@pytest.mark.usefixtures("prefect_harness")
def test_only_an_analysis_canceled_at_the_statement_timeout_is_tried_again(
    results, monkeypatch
):
    study = make_study("PRJ1")
    canceled = make_analysis(study, "ERZ1", external_results_dir=results("ERZ1"))
    missing = make_analysis(
        study, "ERZ2", external_results_dir=results("ERZ2").parent / "x"
    )
    calls = []
    ingest_analysis = assembly_analyses.ingest_analysis

    def cancel_the_first_call(accession):
        calls.append(accession)
        if calls == [canceled.accession]:
            with transaction.atomic(using=MGYP):
                query("SET LOCAL statement_timeout = '1ms'")
                query("SELECT pg_sleep(1)")
        return ingest_analysis(accession)

    monkeypatch.setattr(assembly_analyses, "ingest_analysis", cancel_the_first_call)
    with pytest.raises(
        flows.IngestionFailed, match=f"1 of 2 analyses: {missing.accession}$"
    ):
        flows.ingest_assembly_proteins_chunk([canceled.accession, missing.accession])
    assert calls == [canceled.accession, canceled.accession, missing.accession]
    assert records() == [("ERZ1", "6.0", canceled.accession)]


@pytest.mark.usefixtures("prefect_harness")
def test_a_listing_after_a_chunk_commits_takes_none_of_its_analyses(results):
    study = make_study("PRJ1")
    chunk = [
        make_analysis(study, f"ERZ{n}", external_results_dir=results(f"ERZ{n}"))
        for n in range(2)
    ]
    results_ = flows.ingest_assembly_proteins_chunk([a.accession for a in chunk])
    assert [r.skipped for r in results_] == [False, False]
    assert assembly_analyses.find_pending_analyses() == []


@pytest.mark.usefixtures("prefect_harness")
def test_chunk_runs_are_named_by_their_first_analysis(results):
    study = make_study("PRJ1")
    first, second = [
        make_analysis(
            study, f"ERZ{n}", external_results_dir=results(f"ERZ{n}")
        ).accession
        for n in range(2)
    ]
    runs = [
        flows.ingest_assembly_proteins_chunk(chunk, return_state=True)
        for chunk in ([first, second], [first])
    ]
    with get_client(sync_client=True) as client:
        names = [
            client.read_flow_run(run.state_details.flow_run_id).name for run in runs
        ]
    assert names == [
        f"Ingest the proteins of {first} and 1 more",
        f"Ingest the proteins of {first}",
    ]


def test_an_ingestion_logs_each_step_and_each_chunk_of_new_proteins(
    results, caplog, monkeypatch
):
    monkeypatch.setattr("proteins.models.ALLOCATE_CHUNK", 10)
    analysis = make_analysis(
        make_study("PRJ1"), "ERZ1", external_results_dir=results("ERZ1")
    )
    with caplog.at_level("INFO"):
        proteins = assembly_analyses.ingest_analysis(analysis.accession).proteins

    messages = [r.getMessage() for r in caplog.records if r.name.startswith("proteins")]
    chunks = len(range(0, proteins, 10))
    assert [m.split()[0] for m in messages] == [
        "Read",
        "Looked",
        *["Inserting"] * chunks,
        "Staging",
        "Ingested",
    ]
    assert (
        messages[1]
        == f"Looked up {proteins} proteins: 0 have MGYPs, {proteins} are new"
    )
    assert (
        messages[2] == f"Inserting chunk 1 of {chunks}: 10 of {proteins} new proteins"
    )


@pytest.mark.usefixtures("prefect_harness")
def test_by_hand_one_mgya_or_every_analysis_of_one_erz_of_versions_with_rules(results):
    study = make_study("PRJ1")
    legacy = make_analysis(study, "ERZ1", version="V5")
    v6 = make_analysis(study, "ERZ1", external_results_dir=results("ERZ1"))
    v6_1 = make_analysis(
        study, "ERZ1", version="V6.1", external_results_dir=v6.external_results_dir
    )
    other = make_analysis(study, "ERZ2", external_results_dir=results("ERZ2"))

    flows.ingest_analysis_proteins(other.accession)
    assert records() == [("ERZ2", "6.0", other.accession)]
    flows.ingest_analysis_proteins("ERZ1")
    assert records() == [
        ("ERZ1", "6.0", v6.accession),
        ("ERZ1", "6.1", v6_1.accession),
        ("ERZ2", "6.0", other.accession),
    ]
    with pytest.raises(ValueError, match="gene-caller rules"):
        flows.ingest_analysis_proteins(legacy.accession)


def test_genes_are_staged_with_the_gene_callers_of_the_version(results):
    analysis = make_analysis(
        make_study("PRJ1"), "ERZ1", external_results_dir=results("ERZ1")
    )
    assembly_analyses.ingest_analysis(analysis.accession)
    assert set(
        StagedOccurrence.objects.values_list("gene_caller__name", flat=True)
    ) == {"Pyrodigal", "FragGeneScanRS"}


def test_genes_of_a_caller_the_version_does_not_have_fail(results, monkeypatch):
    analysis = make_analysis(
        make_study("PRJ1"), "ERZ1", version="V6.1", external_results_dir=results("ERZ1")
    )
    monkeypatch.setitem(GeneCaller.BY_PIPELINE_VERSION, "6.1", {"Pyrodigal": True})
    with pytest.raises(InvalidInput, match="FragGeneScanRS"):
        assembly_analyses.ingest_analysis(analysis.accession)
    assert records() == []


def test_an_analysis_of_a_version_without_rules_fails(results):
    analysis = make_analysis(
        make_study("PRJ1"), "ERZ1", version="V5", external_results_dir=results("ERZ1")
    )
    with pytest.raises((NotImplementedError, UnsupportedPipelineVersion)):
        assembly_analyses.ingest_analysis(analysis.accession)
    assert records() == []


def test_an_analysis_without_its_files_fails(results):
    analysis = make_analysis(make_study("PRJ1"), "ERZ1", external_results_dir="ERZ1")
    with pytest.raises(FileNotFoundError):
        assembly_analyses.ingest_analysis(analysis.accession)
    assert records() == []
    assert query("SELECT count(*) FROM staged_protein") == [(0,)]


def test_an_analysis_not_yet_copied_out_fails(results):
    analysis = make_analysis(make_study("PRJ1"), "ERZ1")
    with pytest.raises(ValueError, match="no external results dir"):
        assembly_analyses.ingest_analysis(analysis.accession)
    assert records() == []


def test_a_private_analysis_is_read_from_the_private_results_root(results, monkeypatch):
    analysis = make_analysis(make_study("PRJ1"), "ERZ1", external_results_dir="ERZ1")
    analysis.is_private = True
    analysis.save()
    monkeypatch.setattr(settings.EMG_CONFIG.slurm, "private_results_dir", "/private")
    assert analysis.predicted_genes_files().proteins == Path(
        "/private/ERZ1/cds/ERZ1_predicted_cds.faa.gz"
    )
